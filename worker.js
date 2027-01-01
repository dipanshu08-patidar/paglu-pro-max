// Paglu Pro × Paglu Max — Atomic Real-Time Sync Worker (v4)
// Uses existing BESTIE_KV binding with SEPARATE keys per role so phones NEVER overwrite each other!

const K_META_BAD = "pm_v4_meta_badmosh";
const K_META_DON = "pm_v4_meta_don";
const K_NOTES_BAD = "pm_v4_notes_badmosh";
const K_NOTES_DON = "pm_v4_notes_don";
const K_CORE = "pm_v4_core";
const K_LEGACY = "paglu_pro_max_state_v1";

// In-isolate RAM cache for near-instant read-after-write within the same edge PoP
const _ram = {
  metaBad: null,
  metaDon: null,
  notesBad: null,
  notesDon: null,
  core: null,
  hydratedAt: 0
};

function json(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: {
      "Content-Type": "application/json",
      "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0",
      "Pragma": "no-cache",
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type"
    }
  });
}

async function kvGetJson(env, key, fallback = null) {
  try {
    const raw = await env.BESTIE_KV.get(key);
    return raw ? JSON.parse(raw) : fallback;
  } catch (e) {
    return fallback;
  }
}

async function loadAll(env, forceRefresh = false) {
  const now = Date.now();
  // Always refresh from KV at least every 1500ms if idle, or on explicit write
  if (forceRefresh || !_ram.core || now - _ram.hydratedAt > 1200) {
    let [metaBad, metaDon, notesBad, notesDon, core] = await Promise.all([
      kvGetJson(env, K_META_BAD, null),
      kvGetJson(env, K_META_DON, null),
      kvGetJson(env, K_NOTES_BAD, null),
      kvGetJson(env, K_NOTES_DON, null),
      kvGetJson(env, K_CORE, null)
    ]);

    // One-time seamless migration from legacy single key if v4 core doesn't exist yet
    if (!core && !notesBad && !notesDon) {
      const legacy = await kvGetJson(env, K_LEGACY, null);
      if (legacy && typeof legacy === "object") {
        const lNotes = Array.isArray(legacy.notes) ? legacy.notes : [];
        notesBad = lNotes.filter(n => n && n.author === "badmosh");
        notesDon = lNotes.filter(n => n && n.author === "don");
        metaBad = (legacy.chatMeta && legacy.chatMeta.badmosh) || {};
        metaDon = (legacy.chatMeta && legacy.chatMeta.don) || {};
        core = { ...legacy };
        delete core.notes;
        if (core.chatMeta) {
          core.chatMeta = {
            wallpaper: core.chatMeta.wallpaper || { mode: "classic", updatedAt: 0 },
            disappear: core.chatMeta.disappear || { mode: "off", updatedAt: 0 }
          };
        }
        await Promise.all([
          env.BESTIE_KV.put(K_META_BAD, JSON.stringify(metaBad)),
          env.BESTIE_KV.put(K_META_DON, JSON.stringify(metaDon)),
          env.BESTIE_KV.put(K_NOTES_BAD, JSON.stringify(notesBad)),
          env.BESTIE_KV.put(K_NOTES_DON, JSON.stringify(notesDon)),
          env.BESTIE_KV.put(K_CORE, JSON.stringify(core))
        ]);
      }
    }

    // Keep whichever is newer between KV and RAM so same-PoP writes never appear to revert!
    const pickMeta = (ramM, kvM) => {
      if (!ramM) return kvM || {};
      if (!kvM) return ramM;
      return {
        lastSeen: Math.max(ramM.lastSeen || 0, kvM.lastSeen || 0),
        lastReadAt: Math.max(ramM.lastReadAt || 0, kvM.lastReadAt || 0),
        typingAt: (kvM.typingUpdatedAt || 0) > (ramM.typingUpdatedAt || 0) ? (kvM.typingAt || 0) : (ramM.typingAt || 0),
        typingUpdatedAt: Math.max(ramM.typingUpdatedAt || 0, kvM.typingUpdatedAt || 0)
      };
    };
    const mergeNoteArr = (a = [], b = []) => {
      const m = new Map();
      for (const n of (a || [])) if (n && n.id) m.set(n.id, n);
      for (const n of (b || [])) {
        if (!n || !n.id) continue;
        const prev = m.get(n.id);
        if (!prev || (n.updatedAt || n.createdAt || 0) >= (prev.updatedAt || prev.createdAt || 0)) m.set(n.id, n);
      }
      return Array.from(m.values());
    };

    _ram.metaBad = pickMeta(_ram.metaBad, metaBad);
    _ram.metaDon = pickMeta(_ram.metaDon, metaDon);
    _ram.notesBad = mergeNoteArr(_ram.notesBad, notesBad);
    _ram.notesDon = mergeNoteArr(_ram.notesDon, notesDon);
    _ram.core = mergeCore(_ram.core, core);
    _ram.hydratedAt = now;
  }
}

function mergeCore(existing, incoming) {
  const ex = existing || {};
  const inc = incoming || {};
  const delNotes = Array.from(new Set([...(ex.deletedNoteIds || []), ...(inc.deletedNoteIds || [])])).slice(-200);
  const delGal = Array.from(new Set([...(ex.deletedGalleryIds || []), ...(inc.deletedGalleryIds || [])])).slice(-100);

  // Gallery merge
  const gm = new Map();
  for (const g of (ex.gallery || [])) if (g && g.id && !delGal.includes(g.id)) gm.set(g.id, g);
  for (const g of (inc.gallery || [])) if (g && g.id && !delGal.includes(g.id)) gm.set(g.id, g);
  const gallery = Array.from(gm.values()).sort((a, b) => (b.createdAt || 0) - (a.createdAt || 0)).slice(0, 25);

  // Scores merge (newer updatedAt or reset wins)
  const scoreResetAt = Math.max(ex.scoreResetAt || 0, inc.scoreResetAt || 0);
  const exScTs = ex.scoresUpdatedAt || 0;
  const inScTs = inc.scoresUpdatedAt || 0;
  let scores = ex.scores || inc.scores;
  let streak = ex.streak || inc.streak || { owner: null, count: 0 };
  let scoresUpdatedAt = exScTs;
  if (!ex.scores || inScTs > exScTs || (inc.scoreResetAt || 0) > (ex.scoreResetAt || 0)) {
    scores = inc.scores || ex.scores;
    streak = inc.streak || streak;
    scoresUpdatedAt = Math.max(exScTs, inScTs, inc.scoreResetAt || 0);
  }

  // History & awardedMatchIds
  const awardedMatchIds = Array.from(new Set([...(ex.awardedMatchIds || []), ...(inc.awardedMatchIds || [])])).slice(-120);
  const hm = new Map();
  for (const h of (ex.history || [])) if (h && h.id && (h.id || 0) >= scoreResetAt) hm.set(String(h.id), h);
  for (const h of (inc.history || [])) if (h && h.id && (h.id || 0) >= scoreResetAt) hm.set(String(h.id), h);
  const history = Array.from(hm.values()).sort((a, b) => (b.id || 0) - (a.id || 0)).slice(0, 40);

  // Live games smart merge (per-player merge for hunter & likely; latest updatedAt for turn games)
  const liveGames = { ...(ex.liveGames || {}) };
  if (inc.liveGames && typeof inc.liveGames === "object") {
    for (const [gid, gs] of Object.entries(inc.liveGames)) {
      if (!gs || typeof gs !== "object") continue;
      const prev = liveGames[gid];
      if (!prev) {
        liveGames[gid] = gs;
      } else if (gid === "hunter") {
        // Merge each player's kills independently for the same matchId!
        const sameMatch = (gs.matchId && gs.matchId === prev.matchId) || (!gs.matchId && !prev.matchId);
        if (sameMatch) {
          liveGames.hunter = {
            matchId: gs.matchId || prev.matchId || "",
            scores: {
              badmosh: Math.max((prev.scores && prev.scores.badmosh) || 0, (gs.scores && gs.scores.badmosh) || 0),
              don: Math.max((prev.scores && prev.scores.don) || 0, (gs.scores && gs.scores.don) || 0)
            },
            updatedAt: Math.max(prev.updatedAt || 0, gs.updatedAt || 0)
          };
        } else if ((gs.updatedAt || 0) >= (prev.updatedAt || 0)) {
          liveGames.hunter = gs;
        }
      } else if (gid === "likely") {
        if (gs.idx === prev.idx) {
          liveGames.likely = {
            idx: gs.idx,
            votes: { ...(prev.votes || {}), ...(gs.votes || {}) },
            updatedAt: Math.max(prev.updatedAt || 0, gs.updatedAt || 0)
          };
        } else if ((gs.updatedAt || 0) >= (prev.updatedAt || 0)) {
          liveGames.likely = gs;
        }
      } else if ((gs.updatedAt || 0) >= (prev.updatedAt || 0)) {
        liveGames[gid] = gs;
      }
    }
  }

  // Wallpaper & disappear timer merge
  const em = ex.chatMeta || {};
  const im = inc.chatMeta || {};
  const ew = em.wallpaper || { mode: "classic", updatedAt: 0 };
  const iw = im.wallpaper || { mode: "classic", updatedAt: 0 };
  const ed = em.disappear || { mode: "off", updatedAt: 0 };
  const id = im.disappear || { mode: "off", updatedAt: 0 };

  return {
    ...ex,
    ...inc,
    scores,
    streak,
    scoresUpdatedAt,
    scoreResetAt,
    awardedMatchIds,
    history,
    gallery,
    liveGames,
    deletedNoteIds: delNotes,
    deletedGalleryIds: delGal,
    chatMeta: {
      wallpaper: (iw.updatedAt || 0) >= (ew.updatedAt || 0) ? iw : ew,
      disappear: (id.updatedAt || 0) >= (ed.updatedAt || 0) ? id : ed
    },
    updatedAt: Date.now()
  };
}

function buildResponsePayload() {
  const core = _ram.core || {};
  const metaBad = _ram.metaBad || {};
  const metaDon = _ram.metaDon || {};
  const delSet = new Set(core.deletedNoteIds || []);
  const combinedNotes = [...(_ram.notesBad || []), ...(_ram.notesDon || [])]
    .filter(n => n && n.id && !delSet.has(n.id))
    .sort((a, b) => (a.createdAt || 0) - (b.createdAt || 0))
    .slice(-150);

  // Server-side disappearing messages enforcement
  const cm = core.chatMeta || {};
  const disMode = (cm.disappear && cm.disappear.mode) || "off";
  const nowTs = Date.now();
  const badRead = metaBad.lastReadAt || 0;
  const donRead = metaDon.lastReadAt || 0;
  const finalNotes = combinedNotes.filter(n => {
    if (disMode === "24h" && nowTs - (n.createdAt || 0) > 86400000) return false;
    if (disMode === "7d" && nowTs - (n.createdAt || 0) > 604800000) return false;
    if (disMode === "instant") {
      const oppRead = n.author === "badmosh" ? donRead : badRead;
      if (oppRead > 0 && (n.createdAt || 0) <= oppRead) return false;
    }
    return true;
  });

  return {
    ...core,
    notes: finalNotes,
    chatMeta: {
      badmosh: metaBad,
      don: metaDon,
      wallpaper: cm.wallpaper || { mode: "classic", updatedAt: 0 },
      disappear: cm.disappear || { mode: "off", updatedAt: 0 }
    }
  };
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/api/sync") {
      if (request.method === "OPTIONS") {
        return new Response(null, {
          status: 204,
          headers: {
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
            "Access-Control-Allow-Headers": "Content-Type"
          }
        });
      }
      if (!env.BESTIE_KV) return json({ ok: false, error: "BESTIE_KV binding missing" }, 503);

      try {
        if (request.method === "GET") {
          await loadAll(env, true);
          return json({ ok: true, data: buildResponsePayload(), serverTime: Date.now() });
        }

        if (request.method === "POST") {
          const body = await request.json();
          const serverNow = Date.now();
          await loadAll(env, false);

          // FAST PATH 1: Role-isolated presence / typing / blue-tick read receipt
          // ZERO interference with messages, games, or the other phone!
          if (body && body.mode === "meta" && (body.role === "badmosh" || body.role === "don")) {
            const isBad = body.role === "badmosh";
            const prev = isBad ? (_ram.metaBad || {}) : (_ram.metaDon || {});
            const next = {
              lastSeen: serverNow,
              lastReadAt: body.lastReadAt ? Math.max(prev.lastReadAt || 0, Math.min(serverNow + 2000, body.lastReadAt)) : (prev.lastReadAt || 0),
              typingAt: typeof body.typingAt === "number" ? (body.typingAt > 0 ? serverNow : 0) : (prev.typingAt || 0),
              typingUpdatedAt: serverNow
            };
            if (isBad) _ram.metaBad = next; else _ram.metaDon = next;
            await env.BESTIE_KV.put(isBad ? K_META_BAD : K_META_DON, JSON.stringify(next));
            return json({ ok: true, data: buildResponsePayload(), serverTime: serverNow });
          }

          // FULL MERGED STATE WRITE (split cleanly into per-role keys so nothing is ever lost!)
          const incoming = body && body.data ? body.data : body;
          if (!incoming || typeof incoming !== "object") return json({ ok: false, error: "Invalid payload" }, 400);

          const senderRole = (body && (body.role === "badmosh" || body.role === "don")) ? body.role : null;

          // Merge notes into per-author arrays (Paglu Pro's array & Paglu Max's array never overwrite each other!)
          const delNotes = Array.isArray(body.deletedNoteIds) ? body.deletedNoteIds : [];
          if (Array.isArray(incoming.notes)) {
            const mergeInto = (arr, item) => {
              const m = new Map();
              for (const x of (arr || [])) if (x && x.id) m.set(x.id, x);
              const prev = m.get(item.id);
              if (!prev || (item.updatedAt || item.createdAt || 0) >= (prev.updatedAt || prev.createdAt || 0)) {
                m.set(item.id, item);
              }
              return Array.from(m.values()).slice(-120);
            };
            let badChanged = false, donChanged = false;
            let nBad = _ram.notesBad || [];
            let nDon = _ram.notesDon || [];
            for (const n of incoming.notes) {
              if (!n || !n.id) continue;
              if (n.author === "badmosh") { nBad = mergeInto(nBad, n); badChanged = true; }
              else if (n.author === "don") { nDon = mergeInto(nDon, n); donChanged = true; }
            }
            if (delNotes.length) {
              const ds = new Set(delNotes);
              const bLen = nBad.length, dLen = nDon.length;
              nBad = nBad.filter(n => !ds.has(n.id));
              nDon = nDon.filter(n => !ds.has(n.id));
              if (nBad.length !== bLen) badChanged = true;
              if (nDon.length !== dLen) donChanged = true;
            }
            _ram.notesBad = nBad;
            _ram.notesDon = nDon;
            const writes = [];
            if (badChanged) writes.push(env.BESTIE_KV.put(K_NOTES_BAD, JSON.stringify(nBad)));
            if (donChanged) writes.push(env.BESTIE_KV.put(K_NOTES_DON, JSON.stringify(nDon)));
            if (writes.length) await Promise.all(writes);
          }

          // Update ONLY sender's own meta if provided
          if (senderRole && incoming.chatMeta && incoming.chatMeta[senderRole]) {
            const isBad = senderRole === "badmosh";
            const prev = isBad ? (_ram.metaBad || {}) : (_ram.metaDon || {});
            const incM = incoming.chatMeta[senderRole];
            const next = {
              lastSeen: serverNow,
              lastReadAt: Math.max(prev.lastReadAt || 0, incM.lastReadAt ? Math.min(serverNow + 2000, incM.lastReadAt) : 0),
              typingAt: typeof incM.typingAt === "number" ? (incM.typingAt > 0 ? serverNow : 0) : (prev.typingAt || 0),
              typingUpdatedAt: serverNow
            };
            if (isBad) _ram.metaBad = next; else _ram.metaDon = next;
            await env.BESTIE_KV.put(isBad ? K_META_BAD : K_META_DON, JSON.stringify(next));
          }

          // Merge shared core (scores, history, gallery, liveGames, wallpaper, disappear, deletions)
          const corePatch = { ...incoming, deletedNoteIds: delNotes, deletedGalleryIds: body.deletedGalleryIds || [] };
          delete corePatch.notes;
          _ram.core = mergeCore(_ram.core, corePatch);
          await env.BESTIE_KV.put(K_CORE, JSON.stringify(_ram.core));
          _ram.hydratedAt = serverNow;

          return json({ ok: true, data: buildResponsePayload(), serverTime: serverNow });
        }
      } catch (err) {
        return json({ ok: false, error: String(err && err.message || err) }, 500);
      }
    }

    const res = await env.ASSETS.fetch(request);
    if (url.pathname === "/.well-known/assetlinks.json" || url.pathname === "/manifest.json") {
      const h = new Headers(res.headers);
      h.set("Content-Type", "application/json; charset=utf-8");
      return new Response(res.body, { status: res.status, headers: h });
    }
    return res;
  }
};

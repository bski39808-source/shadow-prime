// Shadow Prime server: static files + WebSocket rooms, vanishing messages, presence.
// Storage: local JSON file by default, or Supabase (Postgres) when SUPABASE_URL + SUPABASE_SERVICE_KEY are set.
const http = require("http"), fs = require("fs"), path = require("path"), crypto = require("crypto");
const { WebSocketServer } = require("ws");
// Load settings from a .env file next to this script (simple KEY=value lines).
try { for (const l of fs.readFileSync(path.join(__dirname, ".env"), "utf8").split(/\r?\n/)) {
  const m = l.match(/^\s*([A-Z_]+)\s*=\s*(.*?)\s*$/); if (m && !l.trim().startsWith("#") && !(m[1] in process.env)) process.env[m[1]] = m[2].replace(/^["']|["']$/g, ""); } } catch {}

const PORT = process.env.PORT || 3000, PUB = path.join(__dirname, "public");
const TTLS = [0, 20, 60, 300], MAX_HISTORY = 100;
const { SUPABASE_URL, SUPABASE_SERVICE_KEY } = process.env;

// ---------- storage adapters: history(room), add(msg), remove(room, ids), pendingExpiries() ----------
function jsonStore() {
  const file = path.join(__dirname, "data.json"); let rooms = {}, dirty = false;
  try { rooms = JSON.parse(fs.readFileSync(file, "utf8")); } catch {}
  setInterval(() => { if (dirty) { dirty = false; fs.writeFile(file, JSON.stringify(rooms), () => {}); } }, 2000);
  return {
    name: "local JSON file",
    async history(r) { return rooms[r] || []; },
    async add(m) { const l = (rooms[m.room] = rooms[m.room] || []); l.push(m); if (l.length > MAX_HISTORY) l.shift(); dirty = true; },
    async remove(r, ids) { rooms[r] = (rooms[r] || []).filter(m => !ids.includes(m.id)); dirty = true; },
    async report(r) { fs.appendFile(path.join(__dirname, "reports.jsonl"), JSON.stringify(r) + "\n", () => {}); },
    async pendingExpiries() { return Object.values(rooms).flat().filter(m => m.exp).map(m => ({ id: m.id, room: m.room, exp: m.exp })); },
  };
}
function supabaseStore() {
  const base = SUPABASE_URL.replace(/\/$/, "") + "/rest/v1/" + (process.env.SUPABASE_TABLE || "shadow_messages");
  const H = { apikey: SUPABASE_SERVICE_KEY, Authorization: "Bearer " + SUPABASE_SERVICE_KEY, "Content-Type": "application/json", Prefer: "return=minimal" };
  if (SUPABASE_SERVICE_KEY.startsWith("sb_")) delete H.Authorization; // new-style sb_ keys go in the apikey header only
  const call = async (url, opt) => { const r = await fetch(url, { headers: H, ...opt }); if (!r.ok) throw new Error("Supabase " + r.status + " " + await r.text()); return r; };
  return {
    name: "Supabase",
    async history(r) { return (await (await call(`${base}?room=eq.${encodeURIComponent(r)}&order=t.desc&limit=${MAX_HISTORY}`)).json()).reverse(); },
    async add(m) { await call(base, { method: "POST", body: JSON.stringify(m) }); },
    async remove(r, ids) { await call(`${base}?id=in.(${ids.join(",")})`, { method: "DELETE" }); },
    async report(r) { await call(base.replace(/[^/]+$/, "shadow_reports"), { method: "POST", body: JSON.stringify(r) }); },
    async pendingExpiries() { return (await (await call(`${base}?exp=gt.0&select=id,room,exp`)).json()); },
  };
}
const store = SUPABASE_URL && SUPABASE_SERVICE_KEY ? supabaseStore() : jsonStore();

// Verifies a Supabase sign-in token and returns the user (or null).
async function verifyToken(token) {
  if (!SUPABASE_URL) return null;
  try {
    const r = await fetch(SUPABASE_URL.replace(/\/$/, "") + "/auth/v1/user", { headers: { apikey: process.env.SUPABASE_ANON_KEY || SUPABASE_SERVICE_KEY, Authorization: "Bearer " + String(token).slice(0, 4000) } });
    return r.ok ? await r.json() : null;
  } catch { return null; }
}

// ---------- http ----------
const MIME = { ".webmanifest": "application/manifest+json", ".png": "image/png", ".svg": "image/svg+xml", ".json": "application/json", ".html": "text/html; charset=utf-8", ".js": "text/javascript", ".css": "text/css" };
const server = http.createServer((req, res) => {
  const u = req.url.split("?")[0];
  if (u === "/config.json") { res.writeHead(200, { "Content-Type": "application/json" }); return res.end(JSON.stringify({ url: SUPABASE_URL || "", key: process.env.SUPABASE_ANON_KEY || "", google: !!(SUPABASE_URL && process.env.SUPABASE_ANON_KEY) })); }
  const f = path.normalize(path.join(PUB, u === "/" ? "/index.html" : u === "/privacy" ? "/privacy.html" : u));
  if (!f.startsWith(PUB)) { res.writeHead(403); return res.end(); }
  fs.readFile(f, (e, buf) => {
    if (e) { res.writeHead(404); return res.end("Not found"); }
    res.writeHead(200, { "Content-Type": MIME[path.extname(f)] || "application/octet-stream" }); res.end(path.extname(f) === ".html" ? String(buf).replace(/{{CONTACT_EMAIL}}/g, process.env.CONTACT_EMAIL || "your-email@example.com") : buf);
  });
});

// ---------- realtime ----------
const wss = new WebSocketServer({ server, maxPayload: 4096 });
const clients = new Map();                       // ws -> {name, room, hits[]}
let pending = [];                                // [{id, room, exp}] awaiting vanish
const send = (ws, o) => ws.readyState === 1 && ws.send(JSON.stringify(o));
const inRoom = room => [...clients].filter(([, c]) => c.room === room).map(([w, c]) => ({ w, c }));
const cast = (room, o) => inRoom(room).forEach(({ w }) => send(w, o));
const presence = room => cast(room, { t: "presence", users: inRoom(room).map(({ c }) => ({ name: c.name, v: c.verified, av: c.avatar })) });
const clean = (s, n) => String(s || "").replace(/[\u0000-\u001f]/g, " ").trim().slice(0, n);

wss.on("connection", ws => {
  ws.on("message", async raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    let c = clients.get(ws);
    try {
      if (m.t === "join") {
        const room = clean(m.room, 24).toLowerCase().replace(/[^a-z0-9-]/g, "");
        let name, verified = false, avatar = "";
        if (m.token) {
          const u = await verifyToken(m.token);
          if (!u) return send(ws, { t: "error", code: "auth", text: "Your sign-in expired. Please sign in again." });
          const md = u.user_metadata || {};
          name = clean(md.full_name || md.name || String(u.email || "").split("@")[0], 20); verified = true;
          avatar = /^https:\/\//.test(md.avatar_url || "") ? String(md.avatar_url).slice(0, 300) : "";
        } else { const g = clean(m.name, 19); name = g && "~" + g; }
        if (!name || !room) return send(ws, { t: "error", text: "Pick a name and a room (letters, numbers, dashes)." });
        if (inRoom(room).some(x => x.w !== ws && x.c.name.toLowerCase() === name.toLowerCase()))
          return send(ws, { t: "error", text: "That name is already standing in this room." });
        const old = c && c.room;
        clients.set(ws, c = { name, room, verified, avatar, hits: c ? c.hits : [] });
        if (old && old !== room) presence(old);
        send(ws, { t: "joined", name, room, verified, history: await store.history(room), now: Date.now() });
        return presence(room);
      }
      if (!c) return;
      if (m.t === "typing") return inRoom(c.room).forEach(({ w }) => w !== ws && send(w, { t: "typing", name: c.name }));
      if (m.t === "report") {
        const now = Date.now(); c.hits = c.hits.filter(h => now - h < 3000);
        if (c.hits.length >= 5) return send(ws, { t: "error", text: "Easy. Too many actions at once." });
        c.hits.push(now);
        await store.report({ id: crypto.randomUUID(), room: c.room, reporter: c.name, author: clean(m.author, 24), msg_id: clean(m.id, 40), text: clean(m.text, 500), t: now });
        return send(ws, { t: "info", text: "Reported. Thank you, we'll review it." });
      }
      if (m.t === "msg") {
        const now = Date.now(); c.hits = c.hits.filter(h => now - h < 3000);
        if (c.hits.length >= 5) return send(ws, { t: "error", text: "Easy. Too many messages at once." });
        c.hits.push(now);
        const text = clean(m.text, 500); if (!text) return;
        const ttl = TTLS.includes(m.ttl) ? m.ttl : 0;
        const msg = { id: crypto.randomUUID(), room: c.room, name: c.name, text, t: now, exp: ttl ? now + ttl * 1000 : 0 };
        await store.add(msg);
        if (msg.exp) pending.push({ id: msg.id, room: msg.room, exp: msg.exp });
        cast(c.room, { t: "msg", msg, now });
      }
    } catch (e) { console.error(e.message); send(ws, { t: "error", text: "The server couldn't save that. Try again." }); }
  });
  ws.on("close", () => { const c = clients.get(ws); clients.delete(ws); if (c) presence(c.room); });
  ws.on("error", () => {});
});

// The server decides when a message vanishes, so it disappears for everyone at once.
setInterval(async () => {
  const now = Date.now(), due = pending.filter(p => p.exp <= now);
  if (!due.length) return;
  pending = pending.filter(p => p.exp > now);
  for (const room of [...new Set(due.map(d => d.room))]) {
    const ids = due.filter(d => d.room === room).map(d => d.id);
    try { await store.remove(room, ids); } catch (e) { console.error(e.message); }
    ids.forEach(id => cast(room, { t: "gone", id }));
  }
}, 1000);

store.pendingExpiries().then(p => { pending = p; }).catch(e => console.error("startup:", e.message));
server.listen(PORT, () => console.log(`Shadow Prime on http://localhost:${PORT}  (storage: ${store.name})`));

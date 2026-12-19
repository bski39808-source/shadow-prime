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
  const ufile = path.join(__dirname, "users.json"); let users = {}, udirty = false;
  try { users = JSON.parse(fs.readFileSync(ufile, "utf8")); } catch {}
  setInterval(() => { if (udirty) { udirty = false; fs.writeFile(ufile, JSON.stringify(users), () => {}); } }, 2000);
  const sfile = path.join(__dirname, "social.json"); let soc = { friends: {}, dms: [], blocks: {}, media: {}, votes: {}, learn: { mentors: {}, subs: {}, reviews: {} } }, sdirty = false;
  try { soc = Object.assign(soc, JSON.parse(fs.readFileSync(sfile, "utf8"))); } catch {}
  setInterval(() => { if (sdirty) { sdirty = false; fs.writeFile(sfile, JSON.stringify(soc), () => {}); } }, 2000);
  return {
    name: "local JSON file",
    async history(r) { return rooms[r] || []; },
    async add(m) { const l = (rooms[m.room] = rooms[m.room] || []); l.push(m); if (l.length > MAX_HISTORY) l.shift(); dirty = true; },
    async remove(r, ids) { rooms[r] = (rooms[r] || []).filter(m => !ids.includes(m.id)); dirty = true; },
    async report(r) { fs.appendFile(path.join(__dirname, "reports.jsonl"), JSON.stringify(r) + "\n", () => {}); },
    async friends(uid) { return Object.values(soc.friends).filter(r => r.a === uid || r.b === uid); },
    async friend(p) { return soc.friends[p] || null; },
    async putFriend(r) { soc.friends[r.pair] = r; sdirty = true; },
    async delFriend(p) { delete soc.friends[p]; sdirty = true; },
    async users(ids) { const o = {}; for (const i of ids) if (users[i]) o[i] = users[i]; return o; },
    async dms(p) { return soc.dms.filter(m => m.pair === p).slice(-MAX_HISTORY); },
    async lastDm(p) { const l = soc.dms.filter(m => m.pair === p); return l[l.length - 1] || null; },
    async addDm(m) { soc.dms.push(m); sdirty = true; },
    async rmDm(ids) { soc.dms = soc.dms.filter(m => !ids.includes(m.id)); sdirty = true; },
    async clearDm(p) { soc.dms = soc.dms.filter(m => m.pair !== p); sdirty = true; },
    async blocked(a, b) { return !!(soc.blocks[a + ":" + b] || soc.blocks[b + ":" + a]); },
    async putBlock(r) { soc.blocks[r.id] = r; sdirty = true; },
    async putMedia(r) { soc.media[r.id] = r; sdirty = true; },
    async lget(t, id) { return soc.learn[t.slice(7)][id] || null; },
    async lput(t, r) { soc.learn[t.slice(7)][r.id] = r; sdirty = true; },
    async ldel(t, id) { delete soc.learn[t.slice(7)][id]; sdirty = true; },
    async lall(t, qs, fn) { return Object.values(soc.learn[t.slice(7)]).filter(fn || (() => true)); },
    async edit(room, id, text, at) { const m = (rooms[room] || []).find(x => x.id === id); if (m) { m.text = text; m.edited = at; dirty = true; } },
    async editDm(id, text, at) { const m = soc.dms.find(x => x.id === id); if (m) { m.text = text; m.edited = at; sdirty = true; } },
    async getMedia(id) { return soc.media[id] || null; },
    async putVote(r) { soc.votes[r.id] = r; sdirty = true; },
    async votes(ids) { return Object.values(soc.votes).filter(v => ids.includes(v.msg_id)); },
    async cleanup(ids) { for (const i of ids) delete soc.media[i]; for (const [k, v] of Object.entries(soc.votes)) if (ids.includes(v.msg_id)) delete soc.votes[k]; sdirty = true; },
    async getUser(id) { return users[id] || null; },
    async delUser(id) { delete users[id]; udirty = true; },
    async byPid(p) { return Object.values(users).find(u => u.pid === p) || null; },
    async putUser(u) { users[u.id] = u; udirty = true; },
    async byCode(c) { return Object.values(users).find(u => u.code === c) || null; },
    async purge(cut) { let n = 0; for (const [k, u] of Object.entries(users)) if (u.kind === "guest" && u.last_seen < cut) { delete users[k]; n++; } if (n) udirty = true; return n; },
    async pendingExpiries() { return Object.values(rooms).flat().filter(m => m.exp).map(m => ({ id: m.id, room: m.room, exp: m.exp })).concat(soc.dms.filter(m => m.exp).map(m => ({ id: m.id, room: "dm:" + m.pair, exp: m.exp }))); },
  };
}
function supabaseStore() {
  const base = SUPABASE_URL.replace(/\/$/, "") + "/rest/v1/" + (process.env.SUPABASE_TABLE || "shadow_messages");
  const H = { apikey: SUPABASE_SERVICE_KEY, Authorization: "Bearer " + SUPABASE_SERVICE_KEY, "Content-Type": "application/json", Prefer: "return=minimal" };
  if (SUPABASE_SERVICE_KEY.startsWith("sb_")) delete H.Authorization; // new-style sb_ keys go in the apikey header only
  const users = base.replace(/[^/]+$/, "shadow_users"), fr = base.replace(/[^/]+$/, "shadow_friends"), dm = base.replace(/[^/]+$/, "shadow_dms"), bl = base.replace(/[^/]+$/, "shadow_blocks"), md = base.replace(/[^/]+$/, "shadow_media"), lt = n => base.replace(/[^/]+$/, n), vt = base.replace(/[^/]+$/, "shadow_votes"), enc = encodeURIComponent;
  const call = async (url, opt) => { const r = await fetch(url, { headers: H, ...opt }); if (!r.ok) throw new Error("Supabase " + r.status + " " + await r.text()); return r; };
  return {
    name: "Supabase",
    async history(r) { return (await (await call(`${base}?room=eq.${encodeURIComponent(r)}&order=t.desc&limit=${MAX_HISTORY}`)).json()).reverse(); },
    async add(m) { await call(base, { method: "POST", body: JSON.stringify(m) }); },
    async remove(r, ids) { await call(`${base}?id=in.(${ids.join(",")})`, { method: "DELETE" }); },
    async report(r) { await call(base.replace(/[^/]+$/, "shadow_reports"), { method: "POST", body: JSON.stringify(r) }); },
    async friends(uid) { return (await call(`${fr}?or=(a.eq.${enc(uid)},b.eq.${enc(uid)})`)).json(); },
    async friend(p) { return (await (await call(`${fr}?pair=eq.${enc(p)}&limit=1`)).json())[0] || null; },
    async putFriend(r) { await call(fr, { method: "POST", headers: { ...H, Prefer: "resolution=merge-duplicates,return=minimal" }, body: JSON.stringify(r) }); },
    async delFriend(p) { await call(`${fr}?pair=eq.${enc(p)}`, { method: "DELETE" }); },
    async users(ids) { if (!ids.length) return {}; const rows = await (await call(`${users}?id=in.(${ids.map(enc).join(",")})`)).json(); return Object.fromEntries(rows.map(u => [u.id, u])); },
    async dms(p) { return (await (await call(`${dm}?pair=eq.${enc(p)}&order=t.desc&limit=${MAX_HISTORY}`)).json()).reverse(); },
    async lastDm(p) { return (await (await call(`${dm}?pair=eq.${enc(p)}&order=t.desc&limit=1`)).json())[0] || null; },
    async addDm(m) { await call(dm, { method: "POST", body: JSON.stringify(m) }); },
    async rmDm(ids) { await call(`${dm}?id=in.(${ids.join(",")})`, { method: "DELETE" }); },
    async clearDm(p) { await call(`${dm}?pair=eq.${enc(p)}`, { method: "DELETE" }); },
    async blocked(a, b) { return (await (await call(`${bl}?or=(id.eq.${enc(a + ":" + b)},id.eq.${enc(b + ":" + a)})&limit=1`)).json()).length > 0; },
    async putBlock(r) { await call(bl, { method: "POST", headers: { ...H, Prefer: "resolution=merge-duplicates,return=minimal" }, body: JSON.stringify(r) }); },
    async putMedia(r) { await call(md, { method: "POST", body: JSON.stringify(r) }); },
    async lget(t, id) { return (await (await call(`${lt(t)}?id=eq.${enc(id)}&limit=1`)).json())[0] || null; },
    async lput(t, r) { await call(lt(t), { method: "POST", headers: { ...H, Prefer: "resolution=merge-duplicates,return=minimal" }, body: JSON.stringify(r) }); },
    async ldel(t, id) { await call(`${lt(t)}?id=eq.${enc(id)}`, { method: "DELETE" }); },
    async lall(t, qs) { return (await call(`${lt(t)}?${qs}`)).json(); },
    async edit(room, id, text, at) { await call(`${base}?id=eq.${enc(id)}`, { method: "PATCH", body: JSON.stringify({ text, edited: at }) }); },
    async editDm(id, text, at) { await call(`${dm}?id=eq.${enc(id)}`, { method: "PATCH", body: JSON.stringify({ text, edited: at }) }); },
    async getMedia(id) { return (await (await call(`${md}?id=eq.${enc(id)}&limit=1`)).json())[0] || null; },
    async putVote(r) { await call(vt, { method: "POST", headers: { ...H, Prefer: "resolution=merge-duplicates,return=minimal" }, body: JSON.stringify(r) }); },
    async votes(ids) { return (await call(`${vt}?msg_id=in.(${ids.map(enc).join(",")})`)).json(); },
    async cleanup(ids) { if (!ids.length) return; const l = ids.map(enc).join(","); await call(`${md}?id=in.(${l})`, { method: "DELETE" }); await call(`${vt}?msg_id=in.(${l})`, { method: "DELETE" }); },
    async delUser(id) { await call(`${users}?id=eq.${encodeURIComponent(id)}`, { method: "DELETE" }); },
    async byPid(p) { return (await (await call(`${users}?pid=eq.${encodeURIComponent(p)}&select=photo&limit=1`)).json())[0] || null; },
    async getUser(id) { return (await (await call(`${users}?id=eq.${encodeURIComponent(id)}&limit=1`)).json())[0] || null; },
    async putUser(u) { await call(users, { method: "POST", headers: { ...H, Prefer: "resolution=merge-duplicates,return=minimal" }, body: JSON.stringify(u) }); },
    async byCode(c) { return (await (await call(`${users}?code=eq.${encodeURIComponent(c)}&limit=1`)).json())[0] || null; },
    async purge(cut) { await call(`${users}?kind=eq.guest&last_seen=lt.${cut}`, { method: "DELETE" }); return 0; },
    async pendingExpiries() { const a = await (await call(`${base}?exp=gt.0&select=id,room,exp`)).json(), d = await (await call(`${dm}?exp=gt.0&select=id,pair,exp`)).json(); return a.concat(d.map(x => ({ id: x.id, room: "dm:" + x.pair, exp: x.exp }))); },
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

const sha = x => crypto.createHash("sha256").update(String(x)).digest("hex");
async function newCode() {
  const A = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  for (;;) { let c = "SP-"; for (const b of crypto.randomBytes(5)) c += A[b % A.length]; if (!(await store.byCode(c))) return c; }
}
const effAvatar = u => u.photo ? `/u/${u.pid}.jpg?v=${u.photo_v || 0}` : (u.avatar || "");
const prof = (u, email) => ({ name: u.name, code: u.code, kind: u.kind, avatar: effAvatar(u), email, created: u.created, onboarded: u.onboarded === true, location: u.location || "", showLoc: !!u.show_location, bio: u.bio || "", age: u.birth_year ? new Date().getFullYear() - u.birth_year : null });
const idents = new Map();
const invites = new Map();                       // uid -> room invites (kept in memory for a day)                        // ws -> verified identity for this connection

// ---------- http ----------
const MIME = { ".webmanifest": "application/manifest+json", ".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".webp": "image/webp", ".svg": "image/svg+xml", ".json": "application/json", ".html": "text/html; charset=utf-8", ".js": "text/javascript", ".css": "text/css" };
const server = http.createServer((req, res) => {
  const u = req.url.split("?")[0];
  if (u === "/learn-cats.json") { res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "public, max-age=300" }); return res.end(JSON.stringify(LEARN)); }
  if (u === "/config.json") { res.writeHead(200, { "Content-Type": "application/json" }); return res.end(JSON.stringify({ url: SUPABASE_URL || "", key: process.env.SUPABASE_ANON_KEY || "", google: !!(SUPABASE_URL && process.env.SUPABASE_ANON_KEY) })); }
  const mm = u.match(/^\/m\/([a-f0-9-]{36})\.jpg$/);
  if (mm) { store.getMedia(mm[1]).then(r => { const t = r && /^data:(image\/(?:jpeg|png|webp));base64,/.exec(r.data || ""); if (!t) { res.writeHead(404); return res.end(); } res.writeHead(200, { "Content-Type": t[1], "Cache-Control": "private, max-age=3600" }); res.end(Buffer.from(r.data.split(",")[1], "base64")); }).catch(() => { res.writeHead(500); res.end(); }); return; }
  const pm = u.match(/^\/u\/([a-f0-9]{10})\.jpg$/);
  if (pm) { store.byPid(pm[1]).then(r => { const b = r && /^data:image\/jpeg;base64,/.test(r.photo || "") ? Buffer.from(r.photo.split(",")[1], "base64") : null; if (!b) { res.writeHead(404); return res.end(); } res.writeHead(200, { "Content-Type": "image/jpeg", "Cache-Control": "public, max-age=31536000, immutable" }); res.end(b); }).catch(() => { res.writeHead(500); res.end(); }); return; }
  const f = path.normalize(path.join(PUB, u === "/" ? "/index.html" : u === "/privacy" ? "/privacy.html" : u));
  if (!f.startsWith(PUB)) { res.writeHead(403); return res.end(); }
  fs.readFile(f, (e, buf) => {
    if (e) { res.writeHead(404); return res.end("Not found"); }
    res.writeHead(200, { "Content-Type": MIME[path.extname(f)] || "application/octet-stream" }); res.end(path.extname(f) === ".html" ? String(buf).replace(/{{CONTACT_EMAIL}}/g, process.env.CONTACT_EMAIL || "your-email@example.com") : buf);
  });
});


// ---------- LearnXD: mentors, subscriptions, ratings ----------
const LEARN = [
  { id: "music", name: "Music", subs: [["piano", "Piano"], ["guitar", "Guitar"], ["singing", "Singing"], ["music-production", "Music production"], ["drums", "Drums"], ["violin", "Violin"]] },
  { id: "education", name: "Education", subs: [["maths", "Maths"], ["english", "English"], ["biology", "Biology"], ["chemistry", "Chemistry"], ["physics", "Physics"], ["exam-prep", "Exam prep"], ["languages", "Languages"]] },
  { id: "technology", name: "Technology", subs: [["coding", "Coding"], ["web-design", "Web design"], ["graphic-design", "Graphic design"], ["video-editing", "Video editing"], ["computer-skills", "Phone and computer skills"]] },
  { id: "food", name: "Food", subs: [["cooking", "Cooking"], ["baking", "Baking"], ["juices", "Smoothies and juices"]] },
  { id: "sports", name: "Sports and fitness", subs: [["football", "Football"], ["basketball", "Basketball"], ["fitness", "Fitness"], ["yoga", "Yoga"], ["swimming", "Swimming"]] },
  { id: "creative", name: "Arts and creative", subs: [["drawing", "Drawing"], ["photography", "Photography"], ["writing", "Writing"], ["fashion", "Fashion and tailoring"], ["crafts", "Crafts"]] },
  { id: "business", name: "Business and careers", subs: [["business", "Business"], ["marketing", "Marketing"], ["public-speaking", "Public speaking"], ["career", "Career coaching"]] },
  { id: "lifestyle", name: "Lifestyle", subs: [["beauty", "Beauty and hair"], ["gaming", "Gaming"], ["study-skills", "Study skills"]] },
];
const SUBS = new Map(LEARN.flatMap(g => g.subs.map(([k, n]) => [k, n])));
const ADMIN_EMAIL = String(process.env.ADMIN_EMAIL || "").toLowerCase();
const isAdmin = id => !!(id && id.verified && ADMIN_EMAIL && String(id.email || "").toLowerCase() === ADMIN_EMAIL);
const eq = encodeURIComponent;
async function cardsFor(rows, uid) {
  const us = await store.users(rows.map(r => r.id));
  const mine = new Set((await store.lall("shadow_subs", `student=eq.${eq(uid)}`, x => x.student === uid)).map(x => x.mentor));
  return rows.map(r => { const u = us[r.id]; return u ? { code: u.code, name: u.name, avatar: effAvatar(u), sub: r.sub, subName: SUBS.get(r.sub) || r.sub, headline: r.headline, price: r.price, rating: r.rcount ? +(r.rsum / r.rcount).toFixed(1) : 0, n: r.rcount || 0, left: Math.max(0, (r.slots || 5) - (r.students || 0)), subscribed: mine.has(r.id) } : null; }).filter(Boolean);
}
async function sendMentor(ws, me, r) {
  const [card] = await cardsFor([r], me);
  const revs = (await store.lall("shadow_reviews", `mentor=eq.${eq(r.id)}&order=t.desc&limit=20`, x => x.mentor === r.id)).sort((a, b) => b.t - a.t).slice(0, 20);
  const mine = await store.lget("shadow_reviews", me + ":" + r.id);
  send(ws, { t: "mentor", m: { ...card, bio: r.bio, students: r.students || 0 }, reviews: revs.map(x => ({ name: x.name, stars: x.stars, text: x.text, t: x.t })), mine: mine ? { stars: mine.stars, text: mine.text } : null });
}
async function sendAdmin(ws) {
  const rows = await store.lall("shadow_mentors", "status=eq.pending&limit=50", x => x.status === "pending"), us = await store.users(rows.map(r => r.id));
  send(ws, { t: "admin_list", list: rows.filter(r => us[r.id]).map(r => ({ code: us[r.id].code, name: us[r.id].name, sub: SUBS.get(r.sub) || r.sub, headline: r.headline, bio: r.bio, price: r.price })) });
}
const mentorMe = (r, admin) => ({ t: "mentor_me", admin, me: r ? { status: r.status, sub: r.sub, headline: r.headline, bio: r.bio, price: r.price, students: r.students || 0, slots: r.slots || 5 } : null });
async function learn(ws, m) {
  const id = idents.get(ws);
  if (!id || !id.onboarded) return send(ws, { t: "error", code: id ? "onboard" : "auth", text: "Finish setting up first." });
  const now = Date.now(); id.lh = (id.lh || []).filter(h => now - h < 10000);
  if (id.lh.length >= 20) return send(ws, { t: "error", text: "Easy. Too many actions at once." }); id.lh.push(now);
  const me = id.uid, admin = isAdmin(id);
  if (m.t === "learn_list") {
    const sub = SUBS.has(m.sub) ? m.sub : "";
    const rows = await store.lall("shadow_mentors", `status=eq.approved${sub ? `&sub=eq.${eq(sub)}` : ""}&limit=200`, r => r.status === "approved" && (!sub || r.sub === sub));
    return send(ws, { t: "learn", sub, mentors: (await cardsFor(rows, me)).sort((a, b) => b.rating - a.rating || b.n - a.n) });
  }
  if (m.t === "mentor_me") { send(ws, mentorMe(await store.lget("shadow_mentors", me), admin)); return admin ? sendAdmin(ws) : undefined; }
  if (m.t === "mentor_apply") {
    const sub = String(m.sub || ""); if (!SUBS.has(sub)) return send(ws, { t: "error", text: "Pick a subject." });
    const u = await store.getUser(me), age = u && u.birth_year ? new Date().getFullYear() - u.birth_year : 0;
    if (age < 19) return send(ws, { t: "error", text: "Mentors must be 18 or older." });
    const headline = clean(m.headline, 70), bio = clean(m.bio, 400), price = Math.round(Math.min(99, Math.max(3.99, +m.price || 3.99)) * 100) / 100;
    if (headline.length < 5 || bio.length < 20) return send(ws, { t: "error", text: "Add a headline and a short bio (at least 20 letters)." });
    const old = await store.lget("shadow_mentors", me);
    const row = { id: me, code: u.code, sub, headline, bio, price, slots: old ? old.slots : 5, status: "pending", created: now, students: old ? old.students : 0, rsum: old ? old.rsum : 0, rcount: old ? old.rcount : 0 };
    await store.lput("shadow_mentors", row); return send(ws, { ...mentorMe(row, admin), sent: true });
  }
  if (m.t === "admin_list") return admin ? sendAdmin(ws) : undefined;
  if (m.t === "admin_decide") {
    if (!admin) return;
    const u = await store.byCode(clean(m.code, 12).toUpperCase()), r = u && await store.lget("shadow_mentors", u.id); if (!r) return;
    r.status = m.ok ? "approved" : "rejected"; await store.lput("shadow_mentors", r);
    socketsOf(u.id).forEach(w => send(w, mentorMe(r, false))); return sendAdmin(ws);
  }
  const u = await store.byCode(clean(m.code, 12).toUpperCase()), r = u && await store.lget("shadow_mentors", u.id);
  if (!r || r.status !== "approved") return send(ws, { t: "error", text: "That mentor wasn\u2019t found." });
  const sid = me + ":" + r.id, has = await store.lget("shadow_subs", sid);
  if (m.t === "learn_mentor") return sendMentor(ws, me, r);
  if (m.t === "learn_sub") {
    if (r.id === me) return send(ws, { t: "error", text: "You can\u2019t subscribe to yourself." });
    if (!has) {
      if ((r.students || 0) >= (r.slots || 5)) return send(ws, { t: "error", text: "This mentor has no free slots right now." });
      await store.lput("shadow_subs", { id: sid, student: me, mentor: r.id, created: now }); r.students = (r.students || 0) + 1; await store.lput("shadow_mentors", r);
      send(ws, { t: "info", text: "Subscribed." });
    }
    return sendMentor(ws, me, r);
  }
  if (m.t === "learn_unsub") {
    if (has) { await store.ldel("shadow_subs", sid); r.students = Math.max(0, (r.students || 0) - 1); await store.lput("shadow_mentors", r); send(ws, { t: "info", text: "Unsubscribed." }); }
    return sendMentor(ws, me, r);
  }
  if (m.t === "learn_rate") {
    const stars = m.stars | 0; if (!has) return send(ws, { t: "error", text: "Subscribe first, then you can rate." });
    if (stars < 1 || stars > 5) return;
    const old = await store.lget("shadow_reviews", sid);
    r.rsum = (r.rsum || 0) - (old ? old.stars : 0) + stars; if (!old) r.rcount = (r.rcount || 0) + 1;
    await store.lput("shadow_reviews", { id: sid, student: me, mentor: r.id, name: id.name, stars, text: clean(m.text, 200), t: now }); await store.lput("shadow_mentors", r);
    send(ws, { t: "info", text: "Thanks for rating." }); return sendMentor(ws, me, r);
  }
}

// ---------- photos, stickers and polls ----------
const pollMeta = new Map();                      // poll message id -> { n options, scope }
function buildBody(m, id) {
  const k = m.kind || "";
  if (!k) { const text = clean(m.text, 500); return text ? { text } : null; }
  if (k === "sticker") { const d = String(m.data || ""); if (/^[a-z0-9-]{1,20}$/.test(d)) return { text: "Sticker", kind: k, data: d }; return d.length <= 100000 && /^data:image\/(png|webp);base64,[A-Za-z0-9+\/=]+$/.test(d) ? { text: "Sticker", kind: k, data: id, media: d } : null; }
  if (k === "poll") { const q = clean(m.q, 120), o = (Array.isArray(m.o) ? m.o : []).slice(0, 4).map(x => clean(x, 40)).filter(Boolean); return q && o.length >= 2 ? { text: q, kind: k, data: JSON.stringify({ q, o }) } : null; }
  if (k === "image") { const d = String(m.data || ""); return d.length <= 200000 && /^data:image\/jpeg;base64,[A-Za-z0-9+\/=]+$/.test(d) ? { text: "Photo", kind: k, data: id, media: d } : null; }
  return null;
}
const imgOk = (o, now) => { o.imgs = (o.imgs || []).filter(h => now - h < 60000); if (o.imgs.length >= 6) return false; o.imgs.push(now); return true; };
async function votesFor(rows, scope, uid) {
  const polls = rows.filter(r => r.kind === "poll"), out = {}; if (!polls.length) return out;
  for (const r of polls) { try { const n = JSON.parse(r.data).o.length; pollMeta.set(r.id, { n, scope }); out[r.id] = { c: Array(n).fill(0), mine: -1 }; } catch {} }
  for (const v of await store.votes(Object.keys(out))) { const e = out[v.msg_id]; if (e && v.opt < e.c.length) { e.c[v.opt]++; if (v.uid === uid) e.mine = v.opt; } }
  return out;
}
async function vote(ws, m) {
  const id = idents.get(ws), meta = pollMeta.get(String(m.id)), c = clients.get(ws);
  if (!id || !id.onboarded || !meta || !Number.isInteger(m.opt) || m.opt < 0 || m.opt >= meta.n) return;
  if (meta.scope.room ? !c || c.room !== meta.scope.room : !meta.scope.pair.split(":").includes(id.uid)) return;
  const now = Date.now(); id.vh = (id.vh || []).filter(h => now - h < 10000); if (id.vh.length >= 15) return; id.vh.push(now);
  await store.putVote({ id: m.id + ":" + id.uid, msg_id: String(m.id), uid: id.uid, opt: m.opt });
  const counts = Array(meta.n).fill(0); for (const v of await store.votes([String(m.id)])) if (v.opt < meta.n) counts[v.opt]++;
  const out = { t: "poll", id: m.id, counts };
  if (meta.scope.room) cast(meta.scope.room, out); else castPair(meta.scope.pair, out);
}

// ---------- friends and one-to-one chats ----------
const pairOf = (a, b) => [a, b].sort().join(":");
const socketsOf = uid => [...idents].filter(([, i]) => i.uid === uid).map(([w]) => w);
const castPair = (pair, o) => pair.split(":").forEach(uid => socketsOf(uid).forEach(w => send(w, o)));
async function socialFor(uid) {
  const rows = await store.friends(uid), us = await store.users(rows.map(r => r.a === uid ? r.b : r.a));
  const out = { friends: [], incoming: [], outgoing: [], invites: [] };
  out.invites = (invites.get(uid) || []).filter(i => Date.now() - i.t < 864e5);
  for (const r of rows) {
    const o = us[r.a === uid ? r.b : r.a]; if (!o) continue;
    const card = { code: o.code, name: o.name, avatar: effAvatar(o), online: socketsOf(o.id).length > 0 };
    if (r.status === "accepted") { const l = await store.lastDm(r.pair); out.friends.push({ ...card, last: l ? { text: l.text, t: l.t, mine: l.sender === uid } : null }); }
    else if (r.b === uid) out.incoming.push(card); else out.outgoing.push(card);
  }
  out.friends.sort((x, y) => ((y.last && y.last.t) || 0) - ((x.last && x.last.t) || 0));
  return out;
}
async function pushSocial(uid) { const ws = socketsOf(uid); if (!ws.length) return; const d = await socialFor(uid); ws.forEach(w => send(w, { t: "social", ...d })); }
async function social(ws, m) {
  const id = idents.get(ws);
  if (!id || !id.onboarded) return send(ws, { t: "error", code: id ? "onboard" : "auth", text: "Finish setting up first." });
  const now = Date.now(); id.sh = (id.sh || []).filter(h => now - h < 10000);
  if (id.sh.length >= 20) return send(ws, { t: "error", text: "Easy. Too many actions at once." });
  id.sh.push(now);
  const me = id.uid;
  if (m.t === "social_get") return send(ws, { t: "social", ...(await socialFor(me)) });
  const code = clean(m.code, 12).toUpperCase(), o = await store.byCode(code);
  const blocked = o ? await store.blocked(me, o.id) : false;
  if (!o || o.id === me || !o.onboarded || blocked) return send(ws, { t: "error", text: m.t === "find" ? "No one has that code." : "That person wasn\u2019t found." });
  const pair = pairOf(me, o.id), row = await store.friend(pair), friends = row && row.status === "accepted";
  const done = async text => { await pushSocial(me); await pushSocial(o.id); if (text) send(ws, { t: "info", text }); };
  if (m.t === "find") return send(ws, { t: "found", user: { code: o.code, name: o.name, avatar: effAvatar(o), status: !row ? "none" : friends ? "friends" : row.a === me ? "sent" : "incoming" } });
  if (m.t === "friend_add") {
    if (friends) return send(ws, { t: "info", text: "You\u2019re already friends." });
    if (row && row.a === me) return send(ws, { t: "info", text: "Request already sent." });
    if (row) { row.status = "accepted"; await store.putFriend(row); return done("You\u2019re now friends."); }
    await store.putFriend({ pair, a: me, b: o.id, status: "pending", created: now }); return done("Request sent.");
  }
  if (m.t === "friend_respond") {
    if (!row) return;
    if (m.accept && !friends && row.b === me) { row.status = "accepted"; await store.putFriend(row); return done("You\u2019re now friends."); }
    await store.delFriend(pair); return done(friends ? "Removed." : "Done.");
  }
  if (m.t === "block") {
    await store.putBlock({ id: me + ":" + o.id, blocker: me, blocked: o.id });
    await store.delFriend(pair); await store.cleanup((await store.dms(pair)).map(x => x.id)); await store.clearDm(pair); pending = pending.filter(p => p.room !== "dm:" + pair);
    send(ws, { t: "dm_cleared", code: o.code }); return done("Blocked.");
  }
  if (m.t === "room_invite") {
    if (!friends) return send(ws, { t: "error", text: "You can only invite friends." });
    const rm = clean(m.room, 24).toLowerCase().replace(/[^a-z0-9-]/g, ""); if (!rm) return;
    const list = (invites.get(o.id) || []).filter(i => now - i.t < 864e5 && !(i.code === id.code && i.room === rm));
    list.push({ code: id.code, name: id.name, avatar: id.hidePhoto ? "" : id.avatar, room: rm, t: now }); invites.set(o.id, list.slice(-20));
    await pushSocial(o.id); return send(ws, { t: "info", text: "Invite sent." });
  }
  if (m.t === "invite_dismiss") { const rm = clean(m.room, 24).toLowerCase(); invites.set(me, (invites.get(me) || []).filter(i => !(i.code === o.code && i.room === rm))); return pushSocial(me); }
  if (!friends) return send(ws, { t: "error", text: "You can only chat with friends." });
  const shape = x => ({ id: x.id, from: x.sender === me ? id.code : o.code, text: x.text, t: x.t, exp: x.exp, kind: x.kind, data: x.data, edited: x.edited });
  if (m.t === "dm_open") { const hist = await store.dms(pair); return send(ws, { t: "dm", code: o.code, name: o.name, avatar: effAvatar(o), history: hist.map(shape), votes: await votesFor(hist, { pair }, me), now }); }
  if (m.t === "dm_send") {
    const mid = crypto.randomUUID(), body = buildBody(m, mid); if (!body) return;
    if (body.media && !imgOk(id, now)) return send(ws, { t: "error", text: "Slow down on photos." });
    const ttl = TTLS.includes(m.ttl) ? m.ttl : 0;
    const msg = { id: mid, pair, sender: me, text: body.text, t: now, exp: ttl ? now + ttl * 1000 : 0, ...(body.kind ? { kind: body.kind, data: body.data } : {}) };
    if (body.media) await store.putMedia({ id: mid, data: body.media, t: now });
    await store.addDm(msg);
    if (msg.kind === "poll") pollMeta.set(mid, { n: JSON.parse(msg.data).o.length, scope: { pair } }); if (msg.exp) pending.push({ id: msg.id, room: "dm:" + pair, exp: msg.exp });
    socketsOf(me).forEach(w => send(w, { t: "dm_msg", code: o.code, msg: shape(msg), now }));
    socketsOf(o.id).forEach(w => send(w, { t: "dm_msg", code: id.code, msg: { ...shape(msg), from: id.code }, now }));
    return done();
  }
  if (m.t === "dm_delete" || m.t === "dm_edit") {
    const mid = String(m.id || "").slice(0, 40), x = (await store.dms(pair)).find(y => y.id === mid && y.sender === me); if (!x) return;
    if (m.t === "dm_delete") { await store.rmDm([mid]); await store.cleanup([mid]); pending = pending.filter(p => p.id !== mid); castPair(pair, { t: "gone", id: mid }); return done(); }
    const text = clean(m.text, 500); if (x.kind || !text) return;
    await store.editDm(mid, text, now); castPair(pair, { t: "edited", id: mid, text, edited: now }); return done();
  }
  if (m.t === "dm_clear") {
    await store.cleanup((await store.dms(pair)).map(x => x.id)); await store.clearDm(pair); pending = pending.filter(p => p.room !== "dm:" + pair);
    socketsOf(me).forEach(w => send(w, { t: "dm_cleared", code: o.code })); socketsOf(o.id).forEach(w => send(w, { t: "dm_cleared", code: id.code }));
    return done("Chat cleared for both of you.");
  }
  if (m.t === "dm_report") {
    const last = (await store.dms(pair)).filter(x => x.sender === o.id).pop();
    await store.report({ id: crypto.randomUUID(), room: "dm", reporter: id.name, author: o.name, msg_id: last ? last.id : "", text: last ? last.text : "", t: now });
    return send(ws, { t: "info", text: "Reported. Thank you, we\u2019ll review it." });
  }
}

// ---------- realtime ----------
const wss = new WebSocketServer({ server, maxPayload: 300000 });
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
      if (m.t === "hello") {
        const now = Date.now(); let u, secret = "", email = "";
        if (m.token) {
          const a = await verifyToken(m.token);
          if (!a) return send(ws, { t: "error", code: "auth", text: "Your sign-in expired. Please sign in again." });
          const md = a.user_metadata || {}; email = String(a.email || "");
          u = (await store.getUser(a.id)) || { id: a.id, kind: "google", code: await newCode(), created: now };
          if (!u.onboarded) u.name = clean(md.full_name || md.name || email.split("@")[0], 20) || "Friend";
          u.avatar = /^https:\/\//.test(md.avatar_url || "") ? String(md.avatar_url).slice(0, 300) : "";
        } else {
          const gid = clean(m.gid, 40), gs = String(m.gsecret || "").slice(0, 80), old = gid && gs ? await store.getUser(gid) : null;
          if (old && old.kind === "guest" && old.secret === sha(gs)) u = old;
          else {
            const nm = clean(m.name, 19);
            if (!nm) return send(ws, { t: "error", code: "name", text: "Pick a name to continue." });
            secret = crypto.randomBytes(16).toString("hex");
            u = { id: crypto.randomUUID(), kind: "guest", name: "~" + nm, avatar: "", code: await newCode(), created: now, secret: sha(secret) };
          }
        }
        if (!u.pid) u.pid = crypto.randomBytes(5).toString("hex");
        u.last_seen = now; await store.putUser(u);
        idents.set(ws, { uid: u.id, code: u.code, name: u.name, verified: u.kind === "google", hidePhoto: m.photo === false, avatar: m.photo === false ? "" : effAvatar(u), onboarded: u.onboarded === true, email, ph: [] });
        return send(ws, { t: "me", profile: prof(u, email), ...(secret ? { gid: u.id, gsecret: secret } : {}) });
      }
      if (m.t === "vote") return vote(ws, m);
      if (["learn_list", "learn_mentor", "mentor_me", "mentor_apply", "admin_list", "admin_decide", "learn_sub", "learn_unsub", "learn_rate"].includes(m.t)) return learn(ws, m);
      if (["social_get", "find", "friend_add", "friend_respond", "block", "dm_open", "dm_send", "dm_clear", "dm_report", "room_invite", "invite_dismiss", "dm_delete", "dm_edit"].includes(m.t)) return social(ws, m);
      if (m.t === "profile") {
        const id = idents.get(ws);
        if (!id) return send(ws, { t: "error", code: "auth", text: "Please sign in first." });
        const now = Date.now(); id.ph = id.ph.filter(h => now - h < 60000);
        if (id.ph.length >= 6) return send(ws, { t: "error", text: "Slow down a little." });
        id.ph.push(now);
        const u = await store.getUser(id.uid);
        if (!u) return send(ws, { t: "error", code: "auth", text: "Please sign in again." });
        if (!u.onboarded) {
          const d = /^(\d{4})-(\d{2})-(\d{2})$/.exec(String(m.dob || ""));
          if (!d) return send(ws, { t: "error", text: "Enter your date of birth." });
          const bd = new Date(+d[1], +d[2] - 1, +d[3]), t = new Date();
          let age = t.getFullYear() - bd.getFullYear();
          if (t < new Date(t.getFullYear(), bd.getMonth(), bd.getDate())) age--;
          if (isNaN(age) || age > 110 || bd > t) return send(ws, { t: "error", text: "That date doesn\u2019t look right." });
          if (age < 13) { await store.delUser(u.id); idents.delete(ws); return send(ws, { t: "error", code: "age", text: "Shadow Prime is for people aged 13 and over. Your details were not saved." }); }
          u.birth_year = bd.getFullYear();
        }
        const nm = clean(m.name, u.kind === "guest" ? 19 : 20);
        if (nm.length < 2) return send(ws, { t: "error", text: "Pick a name with at least 2 letters." });
        u.name = u.kind === "guest" ? "~" + nm : nm;
        u.location = clean(m.location, 40); u.show_location = !!m.showLoc; u.bio = clean(m.bio, 80);
        if (m.photo === "remove") { u.photo = ""; u.photo_v = now; }
        else if (typeof m.photo === "string" && m.photo.length <= 60000 && /^data:image\/jpeg;base64,[A-Za-z0-9+\/=]+$/.test(m.photo)) { u.photo = m.photo; u.photo_v = now; }
        u.onboarded = true; u.last_seen = now;
        await store.putUser(u);
        Object.assign(id, { name: u.name, avatar: id.hidePhoto ? "" : effAvatar(u), onboarded: true });
        return send(ws, { t: "me", profile: prof(u, id.email) });
      }
      if (m.t === "join") {
        const id = idents.get(ws);
        if (!id) return send(ws, { t: "error", code: "auth", text: "Please sign in first." });
        if (!id.onboarded) return send(ws, { t: "error", code: "onboard", text: "Finish setting up your profile first." });
        const room = clean(m.room, 24).toLowerCase().replace(/[^a-z0-9-]/g, "");
        if (!room) return send(ws, { t: "error", text: "Pick a room (letters, numbers, dashes)." });
        if (inRoom(room).some(x => x.w !== ws && x.c.name.toLowerCase() === id.name.toLowerCase()))
          return send(ws, { t: "error", text: "That name is already standing in this room." });
        const old = c && c.room;
        clients.set(ws, c = { uid: id.uid, name: id.name, room, verified: id.verified, avatar: id.avatar, hits: c ? c.hits : [] });
        if (old && old !== room) presence(old);
        const hist = await store.history(room);
        send(ws, { t: "joined", name: id.name, room, verified: id.verified, history: hist, votes: await votesFor(hist, { room }, id.uid), now: Date.now() });
        return presence(room);
      }
      if (m.t === "leave") { if (c) { clients.delete(ws); presence(c.room); } return; }
      if (!c) return;
      if (m.t === "typing") return inRoom(c.room).forEach(({ w }) => w !== ws && send(w, { t: "typing", name: c.name }));
      if (m.t === "report") {
        const now = Date.now(); c.hits = c.hits.filter(h => now - h < 3000);
        if (c.hits.length >= 5) return send(ws, { t: "error", text: "Easy. Too many actions at once." });
        c.hits.push(now);
        await store.report({ id: crypto.randomUUID(), room: c.room, reporter: c.name, author: clean(m.author, 24), msg_id: clean(m.id, 40), text: clean(m.text, 500), t: now });
        return send(ws, { t: "info", text: "Reported. Thank you, we'll review it." });
      }
      if (m.t === "msg_delete" || m.t === "msg_edit") {
        if (!c) return;
        const now = Date.now(); c.hits = c.hits.filter(h => now - h < 3000); if (c.hits.length >= 5) return; c.hits.push(now);
        const mid = String(m.id || "").slice(0, 40), x = (await store.history(c.room)).find(y => y.id === mid && y.uid && y.uid === c.uid); if (!x) return;
        if (m.t === "msg_delete") { await store.remove(c.room, [mid]); await store.cleanup([mid]); pending = pending.filter(p => p.id !== mid); return cast(c.room, { t: "gone", id: mid }); }
        const text = clean(m.text, 500); if (x.kind || !text) return;
        await store.edit(c.room, mid, text, now); return cast(c.room, { t: "edited", id: mid, text, edited: now });
      }
      if (m.t === "msg") {
        const now = Date.now(); c.hits = c.hits.filter(h => now - h < 3000);
        if (c.hits.length >= 5) return send(ws, { t: "error", text: "Easy. Too many messages at once." });
        c.hits.push(now);
        const mid = crypto.randomUUID(), body = buildBody(m, mid); if (!body) return;
        if (body.media && !imgOk(c, now)) return send(ws, { t: "error", text: "Slow down on photos." });
        const ttl = TTLS.includes(m.ttl) ? m.ttl : 0;
        const msg = { id: mid, room: c.room, name: c.name, text: body.text, t: now, exp: ttl ? now + ttl * 1000 : 0, uid: c.uid, ...(body.kind ? { kind: body.kind, data: body.data } : {}) };
        if (body.media) await store.putMedia({ id: mid, data: body.media, t: now });
        await store.add(msg);
        if (msg.kind === "poll") pollMeta.set(mid, { n: JSON.parse(msg.data).o.length, scope: { room: c.room } });
        if (msg.exp) pending.push({ id: msg.id, room: msg.room, exp: msg.exp });
        cast(c.room, { t: "msg", msg, now });
      }
    } catch (e) { console.error(e.message); send(ws, { t: "error", text: "The server couldn't save that. Try again." }); }
  });
  ws.on("close", () => { idents.delete(ws); const c = clients.get(ws); clients.delete(ws); if (c) presence(c.room); });
  ws.on("error", () => {});
});

// The server decides when a message vanishes, so it disappears for everyone at once.
setInterval(async () => {
  const now = Date.now(), due = pending.filter(p => p.exp <= now);
  if (!due.length) return;
  pending = pending.filter(p => p.exp > now);
  for (const room of [...new Set(due.map(d => d.room))]) {
    const ids = due.filter(d => d.room === room).map(d => d.id);
    const isDm = room.startsWith("dm:");
    try { isDm ? await store.rmDm(ids) : await store.remove(room, ids); await store.cleanup(ids); } catch (e) { console.error(e.message); }
    if (isDm) { ids.forEach(id => castPair(room.slice(3), { t: "gone", id })); room.slice(3).split(":").forEach(pushSocial); }
    else ids.forEach(id => cast(room, { t: "gone", id }));
  }
}, 1000);

store.pendingExpiries().then(p => { pending = p; }).catch(e => console.error("startup:", e.message));
server.listen(PORT, () => console.log(`Shadow Prime on http://localhost:${PORT}  (storage: ${store.name})`));

// Guest accounts are deleted after one week without use.
const WEEK = 7 * 864e5;
store.purge(Date.now() - WEEK).catch(() => {});
setInterval(() => store.purge(Date.now() - WEEK).catch(() => {}), 36e5);

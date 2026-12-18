// DuckChat Server – keine Abhängigkeiten, läuft mit Node 18+.  Start: node server.js
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = process.env.PORT || 3000;
const FILE = process.env.DATA_FILE || path.join(__dirname, 'data.json');
let db = { users: {}, msgs: [], sessions: {} };
try { db = JSON.parse(fs.readFileSync(FILE)); } catch {}
let timer;
const save = () => { clearTimeout(timer); timer = setTimeout(() =>
  fs.writeFile(FILE + '.tmp', JSON.stringify(db), e => !e && fs.rename(FILE + '.tmp', FILE, () => {})), 300); };

const clients = new Map(); // userId -> Set(res)
const pub = u => ({ id: u.id, name: u.name, avatar: u.avatar, seen: u.seen, online: clients.has(u.id) });
const push = (uid, ev, d) => (clients.get(uid) || []).forEach(r => r.write(`event: ${ev}\ndata: ${JSON.stringify(d)}\n\n`));
const everyone = (ev, d) => clients.forEach((_, uid) => push(uid, ev, d));
const sha = t => crypto.createHash('sha256').update(t).digest('hex');
const hash = (p, s) => crypto.scryptSync(p, s, 32).toString('hex');
const hits = {};
const limited = ip => { const n = Date.now(), a = (hits[ip] = (hits[ip] || []).filter(t => n - t < 6e4)); a.push(n); return a.length > 15; };
const body = req => new Promise(ok => { let s = ''; req.on('data', c => { s += c; if (s.length > 2e6) req.destroy(); });
  req.on('end', () => { try { ok(JSON.parse(s || '{}')); } catch { ok({}); } }); });
const login = u => { const t = crypto.randomBytes(32).toString('hex'); db.sessions[sha(t)] = u.id; save(); return t; };
const who = (req, url) => { const t = (req.headers.authorization || '').slice(7) || url.searchParams.get('token'); return db.users[db.sessions[sha(t || '')]]; };
const str = (v, n) => String(v || '').trim().slice(0, n);

http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  const J = (c, o) => { res.writeHead(c, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(o)); };
  if (req.method === 'GET' && url.pathname === '/') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    return fs.createReadStream(path.join(__dirname, 'public', 'index.html')).pipe(res);
  }
  if (req.method === 'GET' && url.pathname === '/api/events') {
    const u = who(req, url); if (!u) return J(401, { error: 'Nicht angemeldet' });
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
    const set = clients.get(u.id) || new Set(); const first = !set.size; set.add(res); clients.set(u.id, set);
    push(u.id, 'init', { me: pub(u), users: Object.values(db.users).map(pub), msgs: db.msgs.filter(m => m.from === u.id || m.to === u.id) });
    if (first) everyone('user', pub(u));
    req.on('close', () => { set.delete(res); if (!set.size) { clients.delete(u.id); u.seen = Date.now(); save(); everyone('user', pub(u)); } });
    return;
  }
  if (req.method !== 'POST' || !url.pathname.startsWith('/api/')) return J(404, { error: 'Nicht gefunden' });
  const b = await body(req), p = url.pathname.slice(5);

  if (p === 'register' || p === 'login') {
    if (limited(req.socket.remoteAddress)) return J(429, { error: 'Zu viele Versuche, warte kurz.' });
    const id = str(b.user, 20).toLowerCase(), pw = String(b.pass || '');
    if (p === 'login') {
      const u = db.users[id];
      if (!u || hash(pw, u.salt) !== u.hash) return J(401, { error: 'Benutzername oder Passwort falsch.' });
      return J(200, { token: login(u) });
    }
    if (!/^[a-z0-9_]{3,20}$/.test(id)) return J(400, { error: 'Benutzername: 3–20 Zeichen, nur a–z, 0–9 und _.' });
    if (pw.length < 6) return J(400, { error: 'Passwort braucht mindestens 6 Zeichen.' });
    if (db.users[id]) return J(409, { error: 'Dieser Benutzername ist schon vergeben.' });
    const salt = crypto.randomBytes(16).toString('hex');
    const u = db.users[id] = { id, name: str(b.name, 20) || id, avatar: '', salt, hash: hash(pw, salt), seen: Date.now() };
    save(); everyone('user', pub(u)); return J(200, { token: login(u) });
  }

  const u = who(req, url); if (!u) return J(401, { error: 'Nicht angemeldet' });
  if (p === 'send') {
    const text = str(b.text, 2000), img = String(b.img || '');
    if (!db.users[b.to] || b.to === u.id || (!text && !img)) return J(400, { error: 'Ungültig' });
    if (img && (!img.startsWith('data:image/jpeg;base64,') || img.length > 1.2e6)) return J(400, { error: 'Bild zu groß' });
    const m = { id: crypto.randomUUID(), from: u.id, to: b.to, text, img, reply: b.reply || null, ts: Date.now(), read: false };
    db.msgs.push(m); save(); push(u.id, 'msg', m); push(b.to, 'msg', m); return J(200, {});
  }
  if (p === 'read') {
    db.msgs.forEach(m => { if (m.from === b.from && m.to === u.id) m.read = true; });
    save(); push(u.id, 'read', { from: b.from, by: u.id }); push(b.from, 'read', { from: b.from, by: u.id }); return J(200, {});
  }
  if (p === 'typing') { push(b.to, 'typing', { from: u.id }); return J(200, {}); }
  if (p === 'delete') {
    const m = db.msgs.find(x => x.id === b.id && x.from === u.id); if (!m) return J(404, { error: 'Nicht gefunden' });
    m.del = true; m.text = ''; m.img = ''; save(); push(u.id, 'msg', m); push(m.to, 'msg', m); return J(200, {});
  }
  if (p === 'profile') {
    if (b.name) u.name = str(b.name, 20);
    if (typeof b.avatar === 'string' && b.avatar.length < 80000 && (!b.avatar || b.avatar.startsWith('data:image/jpeg;base64,'))) u.avatar = b.avatar;
    save(); everyone('user', pub(u)); return J(200, {});
  }
  J(404, { error: 'Nicht gefunden' });
}).listen(PORT, () => console.log('DuckChat läuft auf Port ' + PORT));

setInterval(() => clients.forEach(s => s.forEach(r => r.write(': ping\n\n'))), 25000);

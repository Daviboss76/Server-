const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const UP = 'uploads';
fs.mkdirSync(UP, { recursive: true });

let db = { users: {}, chats: {}, statuses: [] };
try { db = JSON.parse(fs.readFileSync('db.json')); } catch (e) {}
const save = () => fs.writeFileSync('db.json', JSON.stringify(db));
const hash = p => crypto.createHash('sha256').update('chat-salt' + p).digest('hex');
const clean = s => String(s || '').replace(/[^\p{L}\p{N}_. -]/gu, '').trim().slice(0, 20);
const dec = s => { try { return decodeURIComponent(String(s || '')); } catch (e) { return ''; } };
const authReq = req => {
  const n = dec(req.headers['x-name']), p = dec(req.headers['x-pass']);
  const u = db.users[n];
  return u && u.p === hash(p) ? n : null;
};
const MIME = {
  '.mp3': 'audio/mpeg', '.m4a': 'audio/mp4', '.ogg': 'audio/ogg', '.wav': 'audio/wav', '.aac': 'audio/aac',
  '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.png': 'image/png', '.gif': 'image/gif', '.webp': 'image/webp',
  '.mp4': 'video/mp4', '.webm': 'video/webm', '.3gp': 'video/3gpp', '.mov': 'video/quicktime',
  '.pdf': 'application/pdf', '.txt': 'text/plain'
};
const MAXUP = 100e6;
const online = new Map();   // nome -> websocket
const sse = new Map();      // nome -> Set(res) (serviço de notificações do Android)
const calls = {};           // callee -> { from, d, ice, h }

const push = (n, o) => (sse.get(n) || []).forEach(r => r.write('data: ' + JSON.stringify(o) + '\n\n'));

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Headers', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
  if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }
  const u = new URL(req.url, 'http://x');

  if (req.method === 'POST' && u.pathname === '/up') {
    const ext = path.extname(u.searchParams.get('n') || '').toLowerCase().replace(/[^.a-z0-9]/g, '').slice(0, 8);
    const id = crypto.randomBytes(8).toString('hex') + ext;
    const out = fs.createWriteStream(path.join(UP, id));
    let size = 0;
    req.on('data', c => { size += c.length; if (size > MAXUP) { req.destroy(); out.destroy(); } });
    req.pipe(out);
    out.on('error', () => {});
    out.on('finish', () => { res.writeHead(200, { 'Content-Type': 'application/json' }); res.end(JSON.stringify({ url: '/f/' + id })); });
    return;
  }

  if (u.pathname === '/events') {
    const n = authReq(req);
    if (!n) { res.writeHead(401); return res.end(); }
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' });
    res.write(': ok\n\n');
    if (!sse.has(n)) sse.set(n, new Set());
    sse.get(n).add(res);
    const hb = setInterval(() => res.write(': ping\n\n'), 25000);
    req.on('close', () => {
      clearInterval(hb);
      const s = sse.get(n);
      if (s) { s.delete(res); if (!s.size) sse.delete(n); }
    });
    const pc = calls[n];
    if (pc && Date.now() - pc.h < 45000) res.write('data: ' + JSON.stringify({ kind: 'call', from: pc.from }) + '\n\n');
    return;
  }

  if (req.method === 'POST' && u.pathname === '/decline') {
    const n = authReq(req);
    if (!n) { res.writeHead(401); return res.end(); }
    const to = clean(u.searchParams.get('to'));
    if (calls[n] && calls[n].from === to) delete calls[n];
    const w = online.get(to);
    if (w) send(w, { t: 'call', from: n, k: 'end' });
    push(n, { kind: 'callend' });
    res.writeHead(200); return res.end('ok');
  }

  if (u.pathname.startsWith('/f/')) {
    const f = path.join(UP, path.basename(u.pathname));
    if (!fs.existsSync(f)) { res.writeHead(404); return res.end(); }
    const size = fs.statSync(f).size, type = MIME[path.extname(f)] || 'application/octet-stream';
    const rg = /bytes=(\d*)-(\d*)/.exec(req.headers.range || '');
    if (rg) {
      let s = rg[1] ? +rg[1] : 0, e = rg[2] ? +rg[2] : size - 1;
      if (!rg[1] && rg[2]) { s = Math.max(0, size - +rg[2]); e = size - 1; }
      e = Math.min(e, size - 1);
      if (s > e || s >= size) { res.writeHead(416, { 'Content-Range': 'bytes */' + size }); return res.end(); }
      res.writeHead(206, { 'Content-Type': type, 'Accept-Ranges': 'bytes', 'Content-Range': `bytes ${s}-${e}/${size}`, 'Content-Length': e - s + 1 });
      return fs.createReadStream(f, { start: s, end: e }).pipe(res);
    }
    res.writeHead(200, { 'Content-Type': type, 'Accept-Ranges': 'bytes', 'Content-Length': size });
    return fs.createReadStream(f).pipe(res);
  }

  res.writeHead(200); res.end('chat server ok');
});

const wss = new WebSocketServer({ server });
const send = (ws, o) => ws.readyState === 1 && ws.send(JSON.stringify(o));
const sendTo = (n, o) => online.has(n) && send(online.get(n), o);
const all = o => online.forEach(w => send(w, o));
const chatsOf = n => Object.values(db.chats).filter(c => c.members.includes(n));
const stat = () => { const lim = Date.now() - 864e5; db.statuses = db.statuses.filter(s => s.h > lim); return db.statuses; };
const profiles = () => Object.fromEntries(Object.entries(db.users).map(([k, v]) => [k, v.photo || null]));

wss.on('connection', ws => {
  let me = null;
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }

    if (m.t === 'auth') {
      const n = clean(m.name), p = String(m.pass || '');
      if (!n || p.length < 3) return send(ws, { t: 'err', e: 'Informe nome e senha (mín. 3 caracteres)' });
      const u = db.users[n];
      if (!u) db.users[n] = { p: hash(p) };
      else if (u.p !== hash(p)) return send(ws, { t: 'err', e: 'Senha incorreta' });
      me = n; online.set(n, ws); save();
      send(ws, { t: 'init', me: n, users: Object.keys(db.users), chats: chatsOf(n), statuses: stat(), online: [...online.keys()], profiles: profiles() });
      all({ t: 'presence', n, on: true });
      const pc = calls[n];
      if (pc && Date.now() - pc.h < 45000) {
        send(ws, { t: 'call', from: pc.from, k: 'offer', d: pc.d });
        pc.ice.forEach(d => send(ws, { t: 'call', from: pc.from, k: 'ice', d }));
      }
      return;
    }
    if (!me) return;

    if (m.t === 'msg') {
      const text = String(m.text || '').slice(0, 2000);
      let att = null;
      if (m.att && String(m.att.url).startsWith('/f/')) {
        att = {
          url: String(m.att.url), name: String(m.att.name || 'arquivo').slice(0, 80),
          kind: ['image', 'video', 'file'].includes(m.att.kind) ? m.att.kind : 'file', size: +m.att.size || 0
        };
      }
      if (!text && !att) return;
      let c = db.chats[m.chat];
      if (!c && String(m.chat).includes('|')) {
        const mem = String(m.chat).split('|');
        if (mem.length === 2 && mem.includes(me) && mem.every(x => db.users[x]))
          c = db.chats[m.chat] = { id: m.chat, group: false, name: '', members: mem, msgs: [] };
      }
      if (!c || !c.members.includes(me)) return;
      const msg = { f: me, t: text, h: Date.now() };
      if (att) msg.a = att;
      const isNew = c.msgs.length === 0;
      c.msgs.push(msg); if (c.msgs.length > 500) c.msgs.shift();
      save();
      const prev = text || (att.kind === 'image' ? '📷 Foto' : att.kind === 'video' ? '🎥 Vídeo' : '📎 ' + att.name);
      c.members.forEach(n => {
        sendTo(n, isNew ? { t: 'chat', chat: c } : { t: 'msg', chat: c.id, m: msg });
        if (n !== me) push(n, { kind: 'msg', chat: c.id, title: c.group ? c.name : me, text: (c.group ? me + ': ' : '') + prev });
      });
    }

    if (m.t === 'group') {
      const name = clean(m.name);
      const mem = [...new Set([me, ...(m.members || []).filter(x => db.users[x])])];
      if (!name || mem.length < 2) return;
      const id = 'g' + crypto.randomBytes(6).toString('hex');
      const c = { id, group: true, name, members: mem, msgs: [] };
      db.chats[id] = c; save();
      mem.forEach(n => sendTo(n, { t: 'chat', chat: c, open: n === me }));
    }

    if (m.t === 'profile') {
      if (!String(m.photo).startsWith('/f/')) return;
      db.users[me].photo = String(m.photo); save();
      all({ t: 'profile', n: me, photo: db.users[me].photo });
    }

    if (m.t === 'status') {
      const s = {
        f: me, text: String(m.text || '').slice(0, 300), h: Date.now(),
        bg: Array.isArray(m.bg) ? m.bg.slice(0, 2).map(x => String(x).slice(0, 9)) : ['#7f5af0', '#2cb67d'],
        music: m.music && String(m.music.url).startsWith('/f/') ? { url: String(m.music.url), title: String(m.music.title || '').slice(0, 60) } : null
      };
      db.statuses.push(s); save(); all({ t: 'status', s });
    }

    if (m.t === 'call') {
      const to = clean(m.to);
      if (!to) return;
      if (m.k === 'offer') {
        const reach = online.has(to) || (sse.get(to) && sse.get(to).size);
        if (!reach) return send(ws, { t: 'call', from: to, k: 'busy' });
        calls[to] = { from: me, d: m.d, ice: [], h: Date.now() };
        push(to, { kind: 'call', from: me });
      } else if (m.k === 'ice') {
        if (calls[to] && calls[to].from === me && calls[to].ice.length < 60) calls[to].ice.push(m.d);
      } else if (['end', 'busy', 'answer'].includes(m.k)) {
        if (calls[me] && calls[me].from === to) { delete calls[me]; push(me, { kind: 'callend' }); }
        else if (calls[to] && calls[to].from === me) { delete calls[to]; push(to, { kind: 'callend' }); }
      }
      sendTo(to, { t: 'call', from: me, k: m.k, d: m.d });
    }
  });
  ws.on('close', () => {
    if (me && online.get(me) === ws) { online.delete(me); all({ t: 'presence', n: me, on: false }); }
  });
});

server.listen(PORT, '0.0.0.0', () => console.log('Servidor na porta ' + PORT));

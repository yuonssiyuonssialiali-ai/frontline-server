// Frontline1989 online server: accounts, friends, rooms and match relay.
const { WebSocketServer } = require('ws');
const fs = require('fs');
const http = require('http');
const crypto = require('crypto');
const PORT = process.env.PORT || 8765;
const FILE = process.env.DATA || __dirname + '/data.json';

// Accounts are kept in Upstash (free) when its two variables are set, otherwise in a local file.
const REDIS_URL = process.env.UPSTASH_REDIS_REST_URL;
const REDIS_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN;
const KEY = 'frontline1989';
async function redis(command) {
  const res = await fetch(REDIS_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + REDIS_TOKEN },
    body: JSON.stringify(command), signal: AbortSignal.timeout(10000) });
  if (!res.ok) throw new Error('database error ' + res.status);
  return (await res.json()).result;
}

let db = {};
let dirty = false;
let saving = false;
async function load() {
  if (REDIS_URL) db = JSON.parse((await redis(['GET', KEY])) || '{}');
  else if (fs.existsSync(FILE)) db = JSON.parse(fs.readFileSync(FILE));
}
async function save() {
  if (!dirty || saving) return;
  dirty = false;
  saving = true;
  try {
    if (REDIS_URL) await redis(['SET', KEY, JSON.stringify(db)]);
    else {
      fs.writeFileSync(FILE + '.tmp', JSON.stringify(db));
      fs.renameSync(FILE + '.tmp', FILE);
    }
  } catch (e) {
    dirty = true; // try again on the next round
    console.error(e.message);
  }
  saving = false;
}
setInterval(save, 5000);
// the host stops the server on every restart: write the last changes first
process.on('SIGTERM', async () => {
  while (saving) await new Promise(r => setTimeout(r, 100));
  await save();
  process.exit(0);
});

const online = new Map(); // id -> socket
const rooms = new Map();  // code -> {host, guest, map, hostSide, army, playing, auto, ranked}
const queues = [[], []];  // [casual, ranked]
// a ranked match abandoned sooner than this counts for nobody (failed loading)
const MIN_RANKED_MS = Number(process.env.MIN_RANKED_MS ?? 30000);
const send = (ws, m) => ws && ws.readyState === 1 && ws.send(JSON.stringify(m));
const err = (ws, text) => send(ws, { t: 'error', text });
const clean = s => String(s || '').replace(/[\u0000-\u001f]/g, '').slice(0, 18) || 'لاعب';
function newId() {
  const a = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let id;
  do { id = Array.from({ length: 6 }, () => a[crypto.randomInt(a.length)]).join(''); } while (db[id]);
  return id;
}
const AVATARS = ['tank', 'abrams', 'sf_us', 'sf_ru', 'apache', 'f16', 'photo'];
const num = v => Math.max(0, Math.min(99999, Math.floor(Number(v)) || 0));
function setCard(u, m) {
  u.name = clean(m.name);
  u.avatar = AVATARS.includes(m.avatar) ? m.avatar : 'tank';
  u.level = num(m.level) || 1;
  u.wins = u.wins || 0; // ranked record, kept by the server
  u.matches = num(m.wins) + num(m.losses);
  u.won = num(m.wins);
  u.pic = typeof m.pic === 'string' && m.pic.length <= 6000 && /^[A-Za-z0-9+/=]*$/.test(m.pic) ? m.pic : '';
  dirty = true;
}
const person = id => {
  const u = db[id];
  return { id, name: u.name, online: online.has(id), avatar: u.avatar || 'tank', level: u.level || 1,
    matches: u.matches || 0, won: u.won || 0, rp: u.rp || 0, pic: u.pic || '' };
};

function friends(id) {
  const u = db[id];
  send(online.get(id), { t: 'friends', list: u.friends.map(person), requests: u.requests.map(person) });
}
function tellFriends(id) { db[id].friends.forEach(f => online.has(f) && friends(f)); }

function roomState(code) {
  const r = rooms.get(code);
  if (!r) return;
  for (const id of [r.host, r.guest]) {
    if (!id) continue;
    send(online.get(id), {
      t: 'room', code, host: person(r.host), guest: r.guest ? person(r.guest) : null,
      you: id === r.host ? 'host' : 'guest', map: r.map, hostSide: r.hostSide,
      ready: !!r.army, playing: r.playing,
    });
  }
}

function profile(id) {
  const u = db[id];
  send(online.get(id), { t: 'profile', rp: u.rp || 0, wins: u.wins || 0, losses: u.losses || 0, recent: u.recent || [] });
}
// the ranked result is applied once per match
function settle(r, winner) {
  if (!r.ranked || r.settled) return;
  r.settled = true;
  for (const id of [r.host, r.guest]) {
    const u = db[id], won = id === winner, before = u.rp || 0;
    u.rp = Math.max(0, before + (won ? 25 : -20));
    u.wins = (u.wins || 0) + (won ? 1 : 0);
    u.losses = (u.losses || 0) + (won ? 0 : 1);
    u.recent = [{ won, name: db[id === r.host ? r.guest : r.host].name, rp: u.rp - before }, ...(u.recent || [])].slice(0, 3);
    profile(id);
  }
  dirty = true;
}
function dequeue(ws) {
  for (const q of queues) {
    const i = q.findIndex(e => e.ws === ws);
    if (i >= 0) q.splice(i, 1);
  }
}
// quick / ranked match: a hidden room that starts at once and is deleted after the battle
function startAuto(a, b, hostSide, ranked) {
  const code = 'auto-' + crypto.randomUUID();
  const map = ranked ? crypto.randomInt(2) : a.map;
  rooms.set(code, { host: a.ws.id, guest: b.ws.id, map, hostSide, playing: true, auto: true, ranked, started: Date.now() });
  a.ws.room = b.ws.room = code;
  const msg = { t: 'start', map, hostSide, ranked, hostArmy: a.armies[hostSide], guestArmy: b.armies[1 - hostSide] };
  send(a.ws, { ...msg, you: 'host' });
  send(b.ws, { ...msg, you: 'guest' });
}

function leave(ws) {
  dequeue(ws);
  const code = ws.room;
  const r = rooms.get(code);
  ws.room = null;
  if (!r) return;
  const other = ws.id === r.host ? r.guest : r.host;
  const o = online.get(other);
  if (r.playing) {
    if (Date.now() - r.started >= MIN_RANKED_MS) settle(r, other);
    send(o, { t: 'peer_left' });
  }
  if (r.auto) {
    rooms.delete(code);
    if (o) o.room = null;
    return;
  }
  if (ws.id === r.host) {
    rooms.delete(code);
    if (o) { o.room = null; send(o, { t: 'room_closed' }); }
  } else {
    r.guest = null; r.army = null; r.playing = false;
    roomState(code);
  }
}

const handlers = {
  card(ws, m) {
    setCard(db[ws.id], m);
    tellFriends(ws.id);
    if (ws.room) roomState(ws.room);
  },
  friend_add(ws, m) {
    const id = String(m.id || '').toUpperCase().trim();
    if (!db[id] || id === ws.id) return err(ws, 'لا يوجد لاعب بهذا المعرّف');
    const me = db[ws.id], him = db[id];
    if (me.friends.includes(id)) return err(ws, 'هو في قائمة أصدقائك');
    if (me.requests.includes(id)) return handlers.friend_answer(ws, { id, ok: true });
    if (!him.requests.includes(ws.id) && him.requests.length < 50) him.requests.push(ws.id);
    dirty = true;
    send(ws, { t: 'info', text: 'أُرسل طلب الصداقة' });
    if (online.has(id)) friends(id);
  },
  friend_answer(ws, m) {
    const me = db[ws.id], id = m.id;
    if (!me.requests.includes(id)) return;
    me.requests = me.requests.filter(x => x !== id);
    if (m.ok && db[id] && me.friends.length < 100) {
      me.friends.push(id);
      db[id].friends.push(ws.id);
      db[id].requests = db[id].requests.filter(x => x !== ws.id);
    }
    dirty = true;
    friends(ws.id);
    if (online.has(id)) friends(id);
  },
  friend_remove(ws, m) {
    if (!db[ws.id].friends.includes(m.id)) return;
    db[ws.id].friends = db[ws.id].friends.filter(x => x !== m.id);
    db[m.id].friends = db[m.id].friends.filter(x => x !== ws.id);
    dirty = true;
    friends(ws.id);
    if (online.has(m.id)) friends(m.id);
  },
  create(ws, m) {
    leave(ws);
    let code;
    do { code = String(crypto.randomInt(100000, 1000000)); } while (rooms.has(code));
    rooms.set(code, { host: ws.id, guest: null, map: m.map ? 1 : 0, hostSide: m.side ? 1 : 0, army: null, playing: false });
    ws.room = code;
    roomState(code);
  },
  join(ws, m) {
    const code = String(m.code || '');
    const r = rooms.get(code);
    if (!r) return err(ws, 'الغرفة غير موجودة');
    if (ws.room === code) return roomState(code);
    if (r.guest) return err(ws, 'الغرفة ممتلئة');
    leave(ws);
    r.guest = ws.id;
    ws.room = code;
    roomState(code);
  },
  leave,
  settings(ws, m) {
    const r = rooms.get(ws.room);
    if (!r || r.host !== ws.id || r.playing) return;
    const side = m.side ? 1 : 0;
    if (side !== r.hostSide) r.army = null; // the guest changes side, so his army changes too
    r.map = m.map ? 1 : 0;
    r.hostSide = side;
    roomState(ws.room);
  },
  ready(ws, m) {
    const r = rooms.get(ws.room);
    if (!r || r.guest !== ws.id || r.playing) return;
    r.army = m.army && typeof m.army === 'object' ? m.army : null;
    roomState(ws.room);
  },
  start(ws, m) {
    const r = rooms.get(ws.room);
    if (!r || r.host !== ws.id || r.playing) return;
    if (!r.guest || !r.army) return err(ws, 'اللاعب الثاني غير جاهز');
    r.playing = true;
    r.started = Date.now();
    const msg = { t: 'start', map: r.map, hostSide: r.hostSide, hostArmy: m.army, guestArmy: r.army };
    send(online.get(r.host), { ...msg, you: 'host' });
    send(online.get(r.guest), { ...msg, you: 'guest' });
  },
  queue(ws, m) {
    leave(ws);
    const obj = a => (a && typeof a === 'object' && Object.keys(a).length ? a : null);
    const armies = Array.isArray(m.armies) ? [obj(m.armies[0]), obj(m.armies[1])] : [null, null];
    const side = m.side ? 1 : 0, ranked = !!m.ranked;
    if (!armies[side]) return err(ws, 'راجع تشكيلتك أولاً');
    const me = { ws, side, armies, map: m.map ? 1 : 0 };
    const q = queues[+ranked];
    for (let i = 0; i < q.length; i++) {
      const o = q[i];
      if (o.ws.id === ws.id || o.ws.readyState !== 1) continue;
      // the one who waited keeps his side when possible, otherwise the newcomer keeps his
      let hostSide = null;
      if (me.armies[1 - o.side]) hostSide = o.side;
      else if (o.armies[1 - side]) hostSide = 1 - side;
      if (hostSide === null) continue;
      q.splice(i, 1);
      return startAuto(o, me, hostSide, ranked);
    }
    q.push(me);
    send(ws, { t: 'queued', ranked });
  },
  queue_cancel(ws) {
    dequeue(ws);
    send(ws, { t: 'queue_off' });
  },
  over(ws, m) {
    const r = rooms.get(ws.room);
    if (!r || r.host !== ws.id || !r.playing) return;
    if (m.winner === 0 || m.winner === 1) settle(r, m.winner === r.hostSide ? r.host : r.guest);
    if (r.auto) {
      rooms.delete(ws.room);
      const g = online.get(r.guest);
      if (g) g.room = null;
      ws.room = null;
      return;
    }
    r.playing = false; r.army = null;
    roomState(ws.room);
  },
  invite(ws, m) {
    if (!ws.room || !db[ws.id].friends.includes(m.id)) return;
    if (!online.has(m.id)) return err(ws, 'الصديق غير متصل');
    send(online.get(m.id), { t: 'invite', code: ws.room, from: person(ws.id) });
    send(ws, { t: 'info', text: 'أُرسلت الدعوة' });
  },
};

// plain HTTP answer for the host's health check; WebSocket uses the same port
const server = http.createServer((req, res) => res.end('Frontline1989 OK'));
const wss = new WebSocketServer({ server, maxPayload: 512 * 1024 });
wss.on('connection', ws => {
  ws.alive = true;
  ws.on('pong', () => (ws.alive = true));
  ws.on('error', () => {});
  ws.on('message', (data, binary) => {
    ws.alive = true;
    if (binary) { // match traffic: pass it to the other player in the room
      const r = rooms.get(ws.room);
      if (!r || !r.playing) return;
      const o = online.get(ws.id === r.host ? r.guest : r.host);
      if (o && o.bufferedAmount < 1 << 20) o.send(data);
      return;
    }
    let m;
    try { m = JSON.parse(data); } catch { return; }
    if (!m || typeof m.t !== 'string') return;
    try {
      if (m.t === 'hello') {
        if (ws.id) return;
        let id = m.id;
        if (!db[id] || db[id].token !== m.token) {
          id = newId();
          db[id] = { token: crypto.randomBytes(16).toString('hex'), name: '', friends: [], requests: [] };
        }
        setCard(db[id], m);
        const old = online.get(id);
        if (old) { leave(old); old.id = null; old.close(); }
        ws.id = id;
        online.set(id, ws);
        send(ws, { t: 'welcome', id, token: db[id].token });
        friends(id);
        profile(id);
        tellFriends(id);
      } else if (ws.id && Object.hasOwn(handlers, m.t)) handlers[m.t](ws, m);
    } catch (e) { console.error(e); }
  });
  ws.on('close', () => {
    if (!ws.id || online.get(ws.id) !== ws) return;
    leave(ws);
    online.delete(ws.id);
    tellFriends(ws.id);
  });
});
setInterval(() => wss.clients.forEach(ws => {
  if (!ws.alive) return ws.terminate();
  ws.alive = false;
  ws.ping();
}), 15000);
load().then(() => {
  server.listen(PORT, () => console.log('Frontline1989 server on port ' + PORT + (REDIS_URL ? ' (Upstash)' : ' (local file)')));
}).catch(e => { console.error('Cannot read the database:', e.message); process.exit(1); });

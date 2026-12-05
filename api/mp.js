// Gloop Gloop multiplayer (test server).
// The game polls this endpoint a few times a second; everything lives in the same
// Upstash Redis the leaderboard uses, so there's no extra service to set up.
//
// POST /api/mp  { op, pid, ... }
//   hello  {pid,name}            -> { online, queue }                 heartbeat + counts for the menu
//   queue  {pid,name}            -> { mid, opp } | { waiting:true }   join the global queue (pairs right away if someone is waiting)
//   qpoll  {pid,name}            -> { mid, opp } | { waiting, online, queue }
//   room   {pid,name}            -> { code }                          make a private room
//   rpoll  {pid,code}            -> { mid, opp } | { waiting:true }
//   join   {pid,name,code}       -> { mid, opp }                      join a friend's room
//   cancel {pid,code?}           -> { ok }                            leave the queue / close a room
//   sync   {pid,mid,msgs,snap}   -> { msgs, snap, oppAge }            in-match relay: attacks, game over, opponent's pit picture
//
// pid is a random id each browser makes for itself; nothing here is a login.

const P = 'gloop:mp:';
const ONLINE_MS = 15000;     // a player counts as online for 15 s after their last call
const QUEUE_MS = 8000;       // a queued player who stops polling drops out after 8 s
const ALPHA = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';

function creds() {
  const url = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
  const token = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
  return url && token ? { url: url.replace(/\/$/, ''), token } : null;
}
async function redis(c, commands) {
  const r = await fetch(c.url + '/pipeline', {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + c.token, 'Content-Type': 'application/json' },
    body: JSON.stringify(commands),
  });
  if (!r.ok) throw new Error('redis ' + r.status);
  const out = await r.json();
  for (const step of out) if (step && step.error) throw new Error(step.error);
  return out.map(s => s.result);
}
function cleanName(n) {
  if (typeof n !== 'string') return '';
  n = n.normalize('NFKC').replace(/[\u0000-\u001f\u007f-\u009f\u200b-\u200f\u2028-\u202e<>]/g, '');
  return [...n.replace(/\s+/g, ' ').trim()].slice(0, 16).join('');
}
const okId = s => typeof s === 'string' && /^[A-Za-z0-9_-]{6,40}$/.test(s);
const rand = (n, set = 'abcdefghijkmnopqrstuvwxyz0123456789') => Array.from({ length: n }, () => set[Math.floor(Math.random() * set.length)]).join('');
async function readBody(req) {
  if (req.body && typeof req.body === 'object') return req.body;
  if (typeof req.body === 'string') { try { return JSON.parse(req.body); } catch { return {}; } }
  let raw = '';
  for await (const chunk of req) { raw += chunk; if (raw.length > 20000) break; }
  try { return JSON.parse(raw); } catch { return {}; }
}

// online count: a sorted set of pid -> last seen
const beat = (pid, now) => [['ZADD', P + 'online', String(now), pid], ['ZREMRANGEBYSCORE', P + 'online', '-inf', String(now - ONLINE_MS)], ['ZCARD', P + 'online']];
const qCount = now => [['ZREMRANGEBYSCORE', P + 'q', '-inf', String(now - QUEUE_MS)], ['ZCARD', P + 'q']];

// a match record plus a "ticket" for each player telling them who they're playing
async function makeMatch(c, a, b, ticketBoth) {
  const mid = rand(12);
  const cmds = [['SET', P + 'match:' + mid, JSON.stringify({ a, b }), 'EX', '3600'],
                ['SET', P + 'ticket:' + b.pid, JSON.stringify({ mid, opp: { name: a.name } }), 'EX', '60']];
  if (ticketBoth) cmds.push(['SET', P + 'ticket:' + a.pid, JSON.stringify({ mid, opp: { name: b.name } }), 'EX', '60']);
  await redis(c, cmds);
  return { mid, opp: { name: b.name } };
}

// pair up everyone in the queue, oldest first. Only one request at a time does this
// (a short lock), so nobody can ever be put in two matches.
async function pairQueue(c, now) {
  const [got] = await redis(c, [['SET', P + 'qlock', '1', 'NX', 'PX', '3000']]);
  if (!got) return;
  try {
    const [, list] = await redis(c, [['ZREMRANGEBYSCORE', P + 'q', '-inf', String(now - QUEUE_MS)], ['ZRANGE', P + 'q', '0', '49']]);
    if (!list || list.length < 2) return;
    // skip anyone who already has a match waiting to be picked up
    const info = await redis(c, list.flatMap(pid => [['EXISTS', P + 'ticket:' + pid], ['GET', P + 'qname:' + pid]]));
    const free = list.map((pid, i) => ({ pid, name: info[2 * i + 1] || 'Guest', busy: info[2 * i] === 1 })).filter(x => !x.busy);
    for (let i = 0; i + 1 < free.length; i += 2) {
      await redis(c, [['ZREM', P + 'q', free[i].pid, free[i + 1].pid]]);
      await makeMatch(c, free[i], free[i + 1], true);
    }
  } finally {
    await redis(c, [['DEL', P + 'qlock']]);
  }
}
const sleep = ms => new Promise(r => setTimeout(r, ms));
async function ticket(c, pid) {
  const [t] = await redis(c, [['GETDEL', P + 'ticket:' + pid]]);
  if (!t) return null;
  try { return JSON.parse(t); } catch { return null; }
}

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (req.method !== 'POST') { res.setHeader('Allow', 'POST'); res.status(405).json({ error: 'Method not allowed' }); return; }
  const c = creds();
  if (!c) { res.status(503).json({ error: 'Multiplayer is not set up on the server yet.' }); return; }
  const body = await readBody(req);
  const op = body.op, pid = body.pid, now = Date.now();
  if (!okId(pid)) { res.status(400).json({ error: 'bad id' }); return; }
  const name = cleanName(body.name) || 'Guest';
  const me = { pid, name };
  try {
    if (op === 'hello') {
      const r = await redis(c, [...beat(pid, now), ...qCount(now)]);
      res.status(200).json({ online: r[2], queue: r[4] }); return;
    }
    if (op === 'queue' || op === 'qpoll') {
      let t = await ticket(c, pid);
      if (t) { await redis(c, [['ZREM', P + 'q', pid]]); res.status(200).json(t); return; }
      const r = await redis(c, [['ZADD', P + 'q', String(now), pid], ['SET', P + 'qname:' + pid, name, 'EX', '60'], ...beat(pid, now), ...qCount(now)]);
      await pairQueue(c, now);
      t = await ticket(c, pid);
      if (t) { await redis(c, [['ZREM', P + 'q', pid]]); res.status(200).json(t); return; }
      res.status(200).json({ waiting: true, online: r[4], queue: r[6] }); return;
    }
    if (op === 'room') {
      for (let k = 0; k < 6; k++) {
        const code = rand(4, ALPHA);
        const [ok] = await redis(c, [['SET', P + 'room:' + code, JSON.stringify(me), 'NX', 'EX', '900']]);
        if (ok) { res.status(200).json({ code }); return; }
      }
      res.status(503).json({ error: 'Could not make a room. Try again.' }); return;
    }
    if (op === 'rpoll') {
      const t = await ticket(c, pid);
      if (t) { res.status(200).json(t); return; }
      const code = String(body.code || '').toUpperCase();
      const r = await redis(c, [['EXPIRE', P + 'room:' + code, '900'], ...beat(pid, now)]);
      res.status(200).json({ waiting: true, open: r[0] === 1, online: r[3] }); return;
    }
    if (op === 'join') {
      const code = String(body.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
      const [raw] = await redis(c, [['GETDEL', P + 'room:' + code]]);
      if (!raw) { res.status(404).json({ error: 'No room with that code. Check it and try again.' }); return; }
      const host = JSON.parse(raw);
      if (host.pid === pid) { res.status(400).json({ error: "That's your own room." }); return; }
      res.status(200).json(await makeMatch(c, me, host)); return;
    }
    if (op === 'cancel') {
      const cmds = [['ZREM', P + 'q', pid]];
      const code = String(body.code || '').toUpperCase();
      if (code) {
        const [raw] = await redis(c, [['GET', P + 'room:' + code]]);
        try { if (raw && JSON.parse(raw).pid === pid) cmds.push(['DEL', P + 'room:' + code]); } catch {}
      }
      await redis(c, cmds);
      res.status(200).json({ ok: true }); return;
    }
    if (op === 'sync') {
      const mid = body.mid;
      if (!okId(mid)) { res.status(400).json({ error: 'bad match' }); return; }
      const [raw] = await redis(c, [['GET', P + 'match:' + mid]]);
      if (!raw) { res.status(404).json({ error: 'gone' }); return; }
      const m = JSON.parse(raw);
      const opp = m.a.pid === pid ? m.b.pid : m.b.pid === pid ? m.a.pid : null;
      if (!opp) { res.status(403).json({ error: 'not in this match' }); return; }
      const msgs = Array.isArray(body.msgs) ? body.msgs.slice(0, 20).map(x => JSON.stringify(x)).filter(s => s.length < 2000) : [];
      const inbox = P + 'in:' + mid + ':';
      const cmds = [];
      if (msgs.length) cmds.push(['RPUSH', inbox + opp, ...msgs], ['EXPIRE', inbox + opp, '900']);
      const iPop = cmds.length; cmds.push(['LPOP', inbox + pid, '50']);
      // the pit picture doubles as a heartbeat: it's stored with the time it arrived
      if (typeof body.snap === 'string' && body.snap.length < 6000) cmds.push(['SET', P + 'snap:' + mid + ':' + pid, now + '|' + body.snap, 'EX', '120']);
      const iSnap = cmds.length; cmds.push(['GET', P + 'snap:' + mid + ':' + opp]);
      if (body.hb) cmds.push(...beat(pid, now));
      const r = await redis(c, cmds);
      const got = (r[iPop] || []).map(s => { try { return JSON.parse(s); } catch { return null; } }).filter(Boolean);
      const raw2 = r[iSnap] || '', bar = raw2.indexOf('|'), seen = bar > 0 ? Number(raw2.slice(0, bar)) : 0;
      res.status(200).json({ msgs: got, snap: bar > 0 ? raw2.slice(bar + 1) : null, oppAge: seen ? now - seen : null }); return;
    }
    res.status(400).json({ error: 'unknown op' });
  } catch (e) {
    res.status(502).json({ error: 'The game server could not be reached. Try again in a moment.' });
  }
};

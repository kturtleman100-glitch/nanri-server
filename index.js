// 난리법석 RPG 멀티플레이 서버 (Node.js + WebSocket)
// - 공개 서버 1·2·3 (채널), 채널마다 최대 MAX_PER_CHANNEL명
// - 플레이어 위치·모습·동작 전달, 글자 채팅, 몬스터 공유(피해·처치·위치), 음성 채팅 연결(WebRTC 신호) 전달
// - PvP: 결투 신청·수락, 맞힌 피해, 쓰러짐, 진 사람의 아이템·금화를 이긴 사람에게 전달 (판정은 각자 게임에서)
// - 게임 진행(레벨·아이템·저장)은 각자 브라우저에 그대로 있고, 서버는 같은 채널 사람들끼리 소식만 전해 준다
import http from 'node:http';
import { WebSocketServer } from 'ws';

const PORT = Number(process.env.PORT) || 8787;
const CHANNELS = ['1', '2', '3'];
const MAX_PER_CHANNEL = 40;
const MAX_MSG_BYTES = 64 * 1024; // PvP 전리품(아이템 여러 개)이 들어갈 만큼
const NAME_MAX = 12;
const CHAT_MAX = 120;

let nextId = 1;
const channels = new Map(CHANNELS.map((c) => [c, new Map()])); // 채널 → (id → 플레이어)

// 아주 간단한 욕설 가리기 (글자 채팅)
const BAD = ['씨발', '시발', 'ㅅㅂ', '병신', 'ㅂㅅ', '좆', '개새', '닥쳐', '꺼져', 'fuck', 'shit'];
function cleanText(t, max) {
  let s = String(t ?? '').replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, max);
  for (const w of BAD) s = s.split(w).join('♡'.repeat(Math.min(3, w.length)));
  return s;
}
const num = (v, d = 0) => (Number.isFinite(+v) ? +v : d);
const str = (v, max) => String(v ?? '').slice(0, max);

/** 모습 정보: 정해진 칸만 짧게 받아 둔다 */
function cleanLook(l = {}) {
  const out = {};
  for (const k of ['race', 'cls', 'job', 'cape', 'cloth', 'aura', 'accessory']) out[k] = str(l[k], 24);
  out.helmet = l.helmet !== false;
  out.height = Math.min(1.3, Math.max(0.7, num(l.height, 1)));
  return out;
}

function publicInfo(p) {
  return { id: p.id, name: p.name, lv: p.lv, look: p.look, s: p.s };
}

function send(ws, obj) {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
}

/** 같은 채널의 다른 사람들에게 */
function broadcast(p, obj, includeSelf = false) {
  const room = channels.get(p.channel);
  if (!room) return;
  const data = JSON.stringify(obj);
  for (const q of room.values()) if ((includeSelf || q !== p) && q.ws.readyState === q.ws.OPEN) q.ws.send(data);
}

function leave(p) {
  const room = channels.get(p.channel);
  if (room && room.delete(p.id)) broadcast(p, { t: 'left', id: p.id });
  p.channel = null;
}

/** 초당 메시지 수 제한 (종류별) */
function allow(p, kind, perSec) {
  const now = Date.now();
  const b = (p.rate[kind] ||= { t: now, n: 0 });
  if (now - b.t > 1000) { b.t = now; b.n = 0; }
  return ++b.n <= perSec;
}

function onMessage(p, raw) {
  if (raw.length > MAX_MSG_BYTES) return;
  let m;
  try { m = JSON.parse(raw); } catch { return; }
  if (!m || typeof m.t !== 'string') return;

  if (m.t === 'join') {
    const ch = String(m.ch);
    if (!channels.has(ch)) return send(p.ws, { t: 'error', msg: '없는 서버예요' });
    if (channels.get(ch).size >= MAX_PER_CHANNEL && p.channel !== ch) return send(p.ws, { t: 'full', ch });
    if (p.channel) leave(p);
    p.name = cleanText(m.name, NAME_MAX) || '모험가';
    p.lv = Math.max(1, Math.min(300, Math.round(num(m.lv, 1))));
    p.look = cleanLook(m.look);
    p.s = null;
    p.channel = ch;
    const room = channels.get(ch);
    room.set(p.id, p);
    send(p.ws, { t: 'welcome', id: p.id, ch, players: [...room.values()].filter((q) => q !== p).map(publicInfo) });
    broadcast(p, { t: 'joined', p: publicInfo(p) });
    return;
  }
  if (!p.channel) return;

  switch (m.t) {
    case 's': { // 내 상태 (1초에 10번쯤)
      if (!allow(p, 's', 30)) return;
      p.s = { x: num(m.x), y: num(m.y), z: num(m.z), yaw: num(m.yaw), a: str(m.a, 24), ar: str(m.ar, 24), hp: num(m.hp), mhp: num(m.mhp, 1), dead: !!m.dead, pv: !!m.pv, du: Math.max(0, Math.round(num(m.du))) };
      broadcast(p, { t: 's', id: p.id, ...p.s });
      break;
    }
    case 'look': { // 모습·레벨·이름이 바뀜
      if (!allow(p, 'look', 4)) return;
      p.look = cleanLook(m.look);
      p.lv = Math.max(1, Math.min(300, Math.round(num(m.lv, p.lv))));
      if (m.name) p.name = cleanText(m.name, NAME_MAX) || p.name;
      broadcast(p, { t: 'look', id: p.id, name: p.name, lv: p.lv, look: p.look });
      break;
    }
    case 'chat': {
      if (!allow(p, 'chat', 2)) return;
      const text = cleanText(m.text, CHAT_MAX);
      if (text) broadcast(p, { t: 'chat', id: p.id, name: p.name, text }, true);
      break;
    }
    case 'fx': { // 공격 동작·발사체 같은 겉모습 (피해 없음)
      if (!allow(p, 'fx', 30)) return;
      broadcast(p, { t: 'fx', id: p.id, k: str(m.k, 16), d: m.d && typeof m.d === 'object' ? m.d : null });
      break;
    }
    case 'mh': // 몬스터 피해
      if (!allow(p, 'mh', 40)) return;
      broadcast(p, { t: 'mh', id: p.id, m: str(m.m, 40), d: Math.max(0, Math.min(1e7, num(m.d))), ar: str(m.ar, 24) });
      break;
    case 'md': // 몬스터 처치
      if (!allow(p, 'md', 20)) return;
      broadcast(p, { t: 'md', id: p.id, m: str(m.m, 40), ar: str(m.ar, 24) });
      break;
    case 'mp': { // 몬스터 위치 (그 구역 대표가 보냄)
      if (!allow(p, 'mp', 12) || !Array.isArray(m.l)) return;
      broadcast(p, { t: 'mp', id: p.id, ar: str(m.ar, 24), l: m.l.slice(0, 60) });
      break;
    }
    case 'rtc': { // 음성 채팅 연결 신호 → 받는 사람에게만
      if (!allow(p, 'rtc', 60)) return;
      const q = channels.get(p.channel)?.get(num(m.to));
      if (q) send(q.ws, { t: 'rtc', from: p.id, data: m.data });
      break;
    }
    case 'pvp': { // PvP 소식 → 받는 사람에게만 (invite · accept · decline · cancel · hit · down · loot)
      const k = str(m.k, 12);
      if (!['invite', 'accept', 'decline', 'cancel', 'hit', 'down', 'loot'].includes(k)) return;
      if (!allow(p, k === 'hit' ? 'pvphit' : 'pvp', k === 'hit' ? 30 : 6)) return;
      const q = channels.get(p.channel)?.get(num(m.to));
      if (!q) return;
      const out = { t: 'pvp', from: p.id, name: p.name, k };
      if (k === 'hit') { out.d = Math.max(0, Math.min(1e7, num(m.d))); out.c = !!m.c; }
      if (k === 'loot') { out.gold = Math.max(0, Math.min(1e12, Math.round(num(m.gold)))); out.items = Array.isArray(m.items) ? m.items.slice(0, 60) : []; }
      send(q.ws, out);
      break;
    }
    case 'voice': // 마이크 켬/끔 알림
      if (!allow(p, 'voice', 4)) return;
      broadcast(p, { t: 'voice', id: p.id, on: !!m.on });
      break;
    default:
  }
}

// ---------- HTTP (상태 확인) + WebSocket ----------
const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  if (req.url?.startsWith('/status')) {
    res.setHeader('Content-Type', 'application/json; charset=utf-8');
    res.end(JSON.stringify({ ok: true, max: MAX_PER_CHANNEL, channels: Object.fromEntries(CHANNELS.map((c) => [c, channels.get(c).size])) }));
    return;
  }
  res.setHeader('Content-Type', 'text/plain; charset=utf-8');
  res.end('난리법석 RPG 서버가 켜져 있어요');
});

const wss = new WebSocketServer({ server, maxPayload: MAX_MSG_BYTES });
wss.on('connection', (ws) => {
  const p = { id: nextId++, ws, channel: null, name: '모험가', lv: 1, look: {}, s: null, rate: {}, alive: true };
  ws.on('pong', () => { p.alive = true; });
  ws.on('message', (data) => onMessage(p, data.toString()));
  ws.on('close', () => leave(p));
  ws.on('error', () => {});
  send(ws, { t: 'hello', id: p.id, channels: Object.fromEntries(CHANNELS.map((c) => [c, channels.get(c).size])), max: MAX_PER_CHANNEL });
});

// 끊긴 연결 정리 (20초마다 확인)
setInterval(() => {
  for (const ws of wss.clients) {
    const p = [...channels.values()].flatMap((r) => [...r.values()]).find((q) => q.ws === ws);
    if (p && !p.alive) { ws.terminate(); continue; }
    if (p) p.alive = false;
    try { ws.ping(); } catch { /* 무시 */ }
  }
}, 20000);

server.listen(PORT, () => console.log(`[난리법석 서버] 포트 ${PORT}에서 대기 중`));

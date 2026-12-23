// 난리법석 RPG 멀티플레이 서버 (Node.js + WebSocket)
// - 공개 서버 1·2·3 (채널), 채널마다 최대 MAX_PER_CHANNEL명
// - 플레이어 위치·모습·동작 전달, 글자 채팅, 몬스터 공유(피해·처치·위치), 음성 채팅 연결(WebRTC 신호) 전달
// - PvP: 결투 신청·수락, 맞힌 피해, 쓰러짐, 진 사람의 아이템·금화를 이긴 사람에게 전달 (판정은 각자 게임에서)
// - 임시 파티: 최대 4명, 초대·수락·나가기·내보내기, 파티 채팅, 경험치 나눔 소식, 길드 초대 전달 (서버가 파티 명단을 관리)
// - 게임 진행(레벨·아이템·저장)은 각자 브라우저에 그대로 있고, 서버는 같은 채널 사람들끼리 소식만 전해 준다
import http from 'node:http';
import { WebSocketServer } from 'ws';

const PORT = Number(process.env.PORT) || 8787;
const CHANNELS = ['1', '2', '3'];
const MAX_PER_CHANNEL = 40;

// ---------- 12-16 관리자: 게임 저장소(Supabase, 은규 계정)에 관리자인지·정지인지 물어본다 (공개 키만 씀) ----------
const SB_URL = process.env.SB_URL || 'https://xvwmwggiwugrexqukvyr.supabase.co';
const SB_KEY = process.env.SB_KEY || 'sb_publishable_buGd_MEDw5DkiS_mdQaZug_zadYcmIW';
async function sbRpc(fn, body) {
  const res = await fetch(`${SB_URL}/rest/v1/rpc/${fn}`, { method: 'POST', headers: { apikey: SB_KEY, Authorization: `Bearer ${SB_KEY}`, 'Content-Type': 'application/json' }, body: JSON.stringify(body), signal: AbortSignal.timeout(8000) });
  const t = await res.text();
  let j = null; try { j = t ? JSON.parse(t) : null; } catch { /* 무시 */ }
  if (!res.ok) throw new Error(j?.message || `HTTP ${res.status}`);
  return j;
}
async function verifyAdmin(sec, user, tok) {
  if (sec.length >= 32) { try { if ((await sbRpc('admin_claim', { p_secret: sec })) === true) return true; } catch { /* 무시 */ } }
  if (user && tok) { try { const d = await sbRpc('acct_load', { p_user: user, p_token: tok }); if (d?.admin === true) return true; } catch { /* 무시 */ } }
  return false;
}
const bans = new Map(); // 'd:기기' · 'u:계정' → 풀리는 시각 (서버를 다시 켜면 비지만 게임 저장소에도 기록됨)
const bannedUntil = (p) => Math.max(bans.get('d:' + p.dev) || 0, p.acc ? bans.get('u:' + p.acc) || 0 : 0);
// 관리자에게 접속 중인 사람 목록 (모든 서버 · 아이디 포함) — 관리자에게만 보낸다
const allPlayers = () => [...channels.values()].flatMap((r) => [...r.values()]);
const findPlayer = (id) => { for (const r of channels.values()) { const q = r.get(id); if (q) return q; } return null; };
let whoTimer = null;
function sendWho() { // 들어오고 나갈 때마다 (0.5초 모아서)
  if (whoTimer) return;
  whoTimer = setTimeout(() => {
    whoTimer = null;
    const admins = allPlayers().filter((q) => q.admin);
    if (!admins.length) return;
    const list = allPlayers().map((q) => ({ id: q.id, ch: q.channel, name: q.name, lv: q.lv, acc: q.acc || '', dev: q.dev || '' }));
    for (const a of admins) send(a.ws, { t: 'admr', k: 'who', list });
  }, 500);
}
function kickBanned(p, until) {
  send(p.ws, { t: 'banned', until });
  setTimeout(() => { try { p.ws.close(4003, 'banned'); } catch { /* 무시 */ } }, 800);
}
const MAX_MSG_BYTES = 16 * 1024; // 아이템은 정리해서 보내므로 16KB면 충분
const NAME_MAX = 12;
const CHAT_MAX = 120;

let nextId = 1;
let nextParty = 1;
const PARTY_MAX = 4;
const parties = new Map(); // 파티 id → { id, leader, members: Set }
const channels = new Map(CHANNELS.map((c) => [c, new Map()])); // 채널 → (id → 플레이어)

// 아주 간단한 욕설 가리기 (글자 채팅)
const BAD = ['씨발', '시발', 'ㅅㅂ', '병신', 'ㅂㅅ', '좆', '개새', '닥쳐', '꺼져', 'fuck', 'shit'];
// 글자·숫자만 받는다 (깊게 겹친 배열·객체를 문자열로 바꾸다 서버가 멈추지 않게)
const prim = (v) => (typeof v === 'string' || typeof v === 'number' ? String(v) : '');
function cleanText(t, max) {
  let s = prim(t).replace(/[\u0000-\u001f\u007f]/g, '').trim().slice(0, max);
  for (const w of BAD) s = s.split(w).join('♡'.repeat(Math.min(3, w.length)));
  return s;
}
const num = (v, d = 0) => { const n = typeof v === 'number' ? v : typeof v === 'string' ? +v : NaN; return Number.isFinite(n) ? n : d; };
const str = (v, max) => prim(v).slice(0, max);
const clamp = (v, lo, hi) => Math.min(hi, Math.max(lo, v));
const word = (v, max) => prim(v).replace(/[^a-zA-Z0-9_]/g, '').slice(0, max);
const safeText = (v, max) => cleanText(v, max).replace(/[<>&"'`\\]/g, '');

// ---------- 다른 사람에게 넘길 내용은 정해진 칸만 골라 새로 만든다 (받은 객체를 그대로 넘기지 않음) ----------
const SLOT_OK = new Set(['weapon', 'helm', 'armor', 'ring', 'amulet', 'cape', 'cloth', 'aura', 'accessory']);
const RARITY_OK = new Set(['common', 'uncommon', 'high', 'superior', 'supreme', 'transcendent']);
const BAD_KEY = new Set(['__proto__', 'constructor', 'prototype']);
function cleanItem(it) {
  if (!it || typeof it !== 'object' || Array.isArray(it) || !SLOT_OK.has(prim(it.slot))) return null;
  const out = { slot: prim(it.slot), rarity: RARITY_OK.has(prim(it.rarity)) ? prim(it.rarity) : 'common', name: safeText(it.name, 40), ilvl: Math.round(clamp(num(it.ilvl, 1), 1, 1000)) };
  if (it.baseId) out.baseId = word(it.baseId, 32);
  if (it.baseName) out.baseName = safeText(it.baseName, 30);
  if (it.wtype) out.wtype = word(it.wtype, 16);
  if (Array.isArray(it.dmg)) out.dmg = [clamp(num(it.dmg[0]), 0, 1e9), clamp(num(it.dmg[1]), 0, 1e9)];
  if (it.armor != null) out.armor = clamp(num(it.armor), 0, 1e9);
  out.stats = {};
  if (it.stats && typeof it.stats === 'object' && !Array.isArray(it.stats)) {
    for (const [k, v] of Object.entries(it.stats).slice(0, 16)) if (/^[a-zA-Z]{1,16}$/.test(k) && !BAD_KEY.has(k)) out.stats[k] = clamp(num(v), -1e9, 1e9);
  }
  if (it.lore) out.lore = safeText(it.lore, 120);
  if (it.unique) out.unique = true;
  const plus = Math.round(clamp(num(it.plus), 0, 1e9));
  if (plus > 0 && !it.costume) out.plus = plus;
  const elem = word(it.elem, 12);
  if (['fire', 'ice', 'lightning', 'poison', 'star'].includes(elem) && out.slot === 'weapon') out.elem = elem;
  if (it.costume) { out.costume = true; out.cos = word(it.cos, 32); }
  out.value = clamp(num(it.value), 0, 1e12);
  return out;
}
function cleanMp(l) {
  return l.slice(0, 60).map((e) => (Array.isArray(e) ? [str(e[0], 40), num(e[1]), num(e[2]), num(e[3]), num(e[4]), str(e[5], 16)] : null)).filter(Boolean);
}
function cleanRtc(d) {
  if (!d || typeof d !== 'object') return null;
  const out = { type: word(d.type, 16) };
  if (d.sdp) out.sdp = str(d.sdp, 8000);
  if (d.candidate && typeof d.candidate === 'object') out.candidate = { candidate: str(d.candidate.candidate, 600), sdpMid: str(d.candidate.sdpMid, 32), sdpMLineIndex: Math.round(clamp(num(d.candidate.sdpMLineIndex), 0, 16)) };
  return out;
}
const HIT_WINDOW = 15000; // 이만큼 안에 실제로 때린 상대만 '쓰러뜨림'·전리품 인정

/** 모습 정보: 정해진 칸만 짧게 받아 둔다 */
function cleanLook(l = {}) {
  const out = {};
  for (const k of ['race', 'cls', 'job', 'cape', 'cloth', 'aura', 'accessory']) out[k] = str(l[k], 24);
  out.guild = safeText(l.guild, 14); // 길드 이름 (머리 위 [길드])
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

// ---------- 임시 파티 ----------
const partyOf = (p) => (p.party ? parties.get(p.party) : null);
function partyState(pt, room) {
  const members = [...pt.members].map((id) => room.get(id)).filter(Boolean).map((q) => ({ id: q.id, name: q.name, lv: q.lv }));
  for (const m of members) { const q = room.get(m.id); if (q) send(q.ws, { t: 'party', k: 'state', leader: pt.leader, members }); }
}
function leaveParty(p, kicked = false) {
  const pt = partyOf(p);
  p.party = 0;
  if (!pt) return;
  const room = channels.get(p.channel);
  pt.members.delete(p.id);
  send(p.ws, { t: 'party', k: 'state', leader: 0, members: [], kicked });
  if (!room) return;
  if (pt.members.size <= 1) { // 혼자 남으면 파티 해산
    for (const id of pt.members) { const q = room.get(id); if (q) { q.party = 0; send(q.ws, { t: 'party', k: 'state', leader: 0, members: [], ended: true }); } }
    parties.delete(pt.id);
    return;
  }
  if (pt.leader === p.id) pt.leader = [...pt.members][0];
  partyState(pt, room);
}

function leave(p) {
  leaveParty(p);
  // 결투 중이었으면 상대의 결투도 끝
  const partner = p.duel && channels.get(p.channel)?.get(p.duel);
  if (partner && partner.duel === p.id) partner.duel = 0;
  p.duel = 0;
  const room = channels.get(p.channel);
  if (room && room.delete(p.id)) { broadcast(p, { t: 'left', id: p.id }); sendWho(); }
  p.channel = null;
}

/** 초당 메시지 수 제한 (종류별) */
function allow(p, kind, perSec) {
  const now = Date.now();
  const b = (p.rate[kind] ||= { t: now, n: 0 });
  if (now - b.t > 1000) { b.t = now; b.n = 0; }
  return ++b.n <= perSec;
}

// 어떤 메시지가 와도 서버 전체가 멈추지 않게 감싼다
function onMessage(p, raw) {
  try {
    handle(p, raw);
  } catch (err) {
    console.error('[메시지 오류]', err?.message);
  }
}

function handle(p, raw) {
  if (raw.length > MAX_MSG_BYTES) return;
  let m;
  try { m = JSON.parse(raw); } catch { return; }
  if (!m || typeof m.t !== 'string') return;

  if (m.t === 'join') {
    if (!allow(p, 'join', 1)) return; // 들어오기 반복 폭주 막기
    const ch = String(m.ch);
    if (!channels.has(ch)) return send(p.ws, { t: 'error', msg: '없는 서버예요' });
    if (channels.get(ch).size >= MAX_PER_CHANNEL && p.channel !== ch) return send(p.ws, { t: 'full', ch });
    if (p.channel) leave(p);
    p.name = cleanText(m.name, NAME_MAX) || '모험가';
    if (reservedName(p.name)) p.name = '모험가';
    // 동시 접속 중 같은 닉네임 중복 차단 (다른 사람이 이미 쓰고 있으면 고유 번호 표시로 구분)
    const nk = p.name.toLowerCase().replace(/\s+/g, '');
    const dup = [...channels.values()].flatMap((r) => [...r.values()]).some((q) => q !== p && q.dev !== p.dev && q.name.toLowerCase().replace(/\s+/g, '') === nk);
    if (dup && nk !== '모험가') p.name = `${p.name.slice(0, 9)}#${p.id % 100}`;
    p.lv = Math.max(1, Math.min(1000, Math.round(num(m.lv, 1))));
    p.look = cleanLook(m.look);
    p.dev = word(m.dev, 64);
    p.acc = str(m.acc, 40).trim().toLowerCase();
    const bu = bannedUntil(p);
    if (bu > Date.now()) return kickBanned(p, bu);
    if (p.dev && !p.banChecked) { // 게임 저장소의 정지 기록도 확인 (기다리지 않고)
      p.banChecked = true;
      sbRpc('ban_check', { p_dev: p.dev, p_user: p.acc }).then((r) => { const u = r?.until ? Date.parse(r.until) : 0; if (u > Date.now()) kickBanned(p, u); }).catch(() => {});
    }
    p.s = null;
    p.channel = ch;
    const room = channels.get(ch);
    room.set(p.id, p);
    send(p.ws, { t: 'welcome', id: p.id, ch, players: [...room.values()].filter((q) => q !== p).map(publicInfo) });
    broadcast(p, { t: 'joined', p: publicInfo(p) });
    sendWho();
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
      p.lv = Math.max(1, Math.min(1000, Math.round(num(m.lv, p.lv))));
      if (m.name) { const nm = cleanText(m.name, NAME_MAX); if (nm && !reservedName(nm)) p.name = nm; }
      broadcast(p, { t: 'look', id: p.id, name: p.name, lv: p.lv, look: p.look });
      sendWho(); // 관리자 목록의 레벨·이름도 바로
      const lpt = partyOf(p);
      if (lpt) partyState(lpt, channels.get(p.channel));
      break;
    }
    case 'chat': {
      if (!allow(p, 'chat', 2)) return;
      if ((p.mutedUntil || 0) > Date.now()) return send(p.ws, { t: 'admr', k: 'err', msg: '채팅이 금지된 상태예요' });
      const text = cleanText(m.text, CHAT_MAX);
      if (text) {
        const digits = text.replace(/\D/g, '');
        const hasPii = /01[016789]\d{6,8}/.test(digits) || digits.length >= 9 || /(https?:\/\/|www\.|@)/i.test(text);
        if (hasPii) {
          p.badChat = (p.badChat || 0) + 1;
          send(p.ws, { t: 'admr', k: 'err', msg: '🛡️ 개인정보나 링크는 채팅에 보낼 수 없어요' });
          if (p.badChat >= 3) { p.mutedUntil = Date.now() + 10 * 60000; p.badChat = 0; send(p.ws, { t: 'adm', k: 'mute', until: p.mutedUntil, by: '안전 시스템' }); }
          break;
        }
        p.badChat = 0;
        broadcast(p, { t: 'chat', id: p.id, name: p.name, text }, true);
        p.recent = [...(p.recent || []).slice(-9), text]; // 신고가 들어오면 확인할 최근 10줄 (메모리에만)
      }
      break;
    }
    case 'fx': { // 공격 동작·발사체 같은 겉모습 (피해 없음)
      if (!allow(p, 'fx', 30)) return;
      const k = str(m.k, 16);
      const d = k === 'anim' && m.d && typeof m.d === 'object' ? { n: str(m.d.n, 24), du: clamp(num(m.d.du), 0, 10) } : null;
      broadcast(p, { t: 'fx', id: p.id, k, d });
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
      broadcast(p, { t: 'mp', id: p.id, ar: str(m.ar, 24), l: cleanMp(m.l) });
      break;
    }
    case 'rtc': { // 음성 채팅 연결 신호 → 받는 사람에게만
      if (!allow(p, 'rtc', 60)) return;
      const q = channels.get(p.channel)?.get(num(m.to));
      if (q) send(q.ws, { t: 'rtc', from: p.id, data: cleanRtc(m.data) });
      break;
    }
    case 'pvp': { // PvP 소식 → 받는 사람에게만 (invite · accept · decline · cancel · hit · down · loot)
      const k = str(m.k, 12);
      if (!['invite', 'accept', 'decline', 'cancel', 'hit', 'down', 'loot'].includes(k)) return;
      if (!allow(p, k === 'hit' ? 'pvphit' : 'pvp', k === 'hit' ? 30 : 6)) return;
      const q = channels.get(p.channel)?.get(num(m.to));
      if (!q) return;
      // 서버가 결투·때림 기록을 보고 진짜일 때만 전달한다
      const now = Date.now();
      const dueling = p.duel === q.id && q.duel === p.id;
      const out = { t: 'pvp', from: p.id, name: p.name, k };
      if (k === 'invite') p.invites.set(q.id, now + 20000);
      else if (k === 'accept') {
        if (!((q.invites.get(p.id) || 0) > now)) return; // 상대가 신청한 적이 없으면 무시
        q.invites.delete(p.id);
        p.duel = q.id;
        q.duel = p.id;
      } else if (k === 'decline') q.invites.delete(p.id);
      else if (k === 'cancel') {
        if (dueling) { p.duel = 0; q.duel = 0; }
      } else if (k === 'hit') {
        if (!(dueling || (p.s?.pv && q.s?.pv))) return; // 결투 상대이거나 둘 다 PvP를 켰을 때만
        out.d = clamp(num(m.d), 0, Math.max(1, (q.s?.mhp || 100) * 0.5)); // 한 번에 최대 체력의 절반까지
        out.c = !!m.c;
        p.hitAt.set(q.id, now);
      } else if (k === 'down') {
        if (!((q.hitAt.get(p.id) || 0) > now - HIT_WINDOW)) return; // 상대가 실제로 나를 때렸을 때만
        if (dueling) { p.duel = 0; q.duel = 0; }
      } else if (k === 'loot') {
        if (!((q.hitAt.get(p.id) || 0) > now - HIT_WINDOW)) return;
        if ((p.lootAt.get(q.id) || 0) > now - 20000) return; // 한 번 쓰러질 때 한 번만
        p.lootAt.set(q.id, now);
        out.gold = Math.round(clamp(num(m.gold), 0, 1e9));
        out.items = Array.isArray(m.items) ? m.items.slice(0, 20).map(cleanItem).filter(Boolean) : [];
      }
      send(q.ws, out);
      break;
    }
    case 'party': { // 임시 파티 (invite · accept · decline · leave · kick · chat · xp · ginv)
      const k = str(m.k, 10);
      if (!['invite', 'accept', 'decline', 'leave', 'kick', 'chat', 'xp', 'ginv'].includes(k)) return;
      if (!allow(p, k === 'xp' ? 'pxp' : k === 'chat' ? 'pchat' : 'party', k === 'xp' ? 10 : k === 'chat' ? 2 : 6)) return;
      const room = channels.get(p.channel);
      const now = Date.now();
      const err = (msg) => send(p.ws, { t: 'party', k: 'err', msg });
      const pt = partyOf(p);
      if (k === 'invite') {
        const q = room.get(num(m.to));
        if (!q || q === p) return;
        if (pt && pt.leader !== p.id) return err('파티장만 초대할 수 있어요');
        if (pt && pt.members.size >= PARTY_MAX) return err('파티는 최대 4명이에요');
        if (q.party) return err(`${q.name}님은 이미 다른 파티에 있어요`);
        p.pinvites.set(q.id, now + 30000);
        send(q.ws, { t: 'party', k: 'invite', from: p.id, name: p.name });
      } else if (k === 'accept') {
        const q = room.get(num(m.to)); // 초대한 사람
        if (!q || !((q.pinvites.get(p.id) || 0) > now)) return err('초대가 끝났어요');
        q.pinvites.delete(p.id);
        let qp = partyOf(q);
        if (qp && qp.leader !== q.id) return err('초대한 사람이 파티장이 아니에요');
        if (qp && qp.members.size >= PARTY_MAX) return err('파티가 가득 찼어요');
        if (p.party) leaveParty(p);
        if (!qp) { qp = { id: nextParty++, leader: q.id, members: new Set([q.id]) }; parties.set(qp.id, qp); q.party = qp.id; }
        qp.members.add(p.id);
        p.party = qp.id;
        partyState(qp, room);
      } else if (k === 'decline') {
        const q = room.get(num(m.to));
        if (q && q.pinvites.delete(p.id)) send(q.ws, { t: 'party', k: 'decline', from: p.id, name: p.name });
      } else if (k === 'leave') leaveParty(p);
      else if (k === 'kick') {
        if (!pt || pt.leader !== p.id) return;
        const q = room.get(num(m.to));
        if (q && q.party === pt.id && q !== p) leaveParty(q, true);
      } else if (k === 'chat') {
        if (!pt) return;
        const text = cleanText(m.text, CHAT_MAX);
        if (!text) return;
        p.recent = [...(p.recent || []).slice(-9), '[파티] ' + text];
        for (const id of pt.members) { const q = room.get(id); if (q) send(q.ws, { t: 'party', k: 'chat', from: p.id, name: p.name, text }); }
      } else if (k === 'xp') { // 몬스터를 잡았다는 소식 → 파티원이 가까우면 각자 경험치를 나눠 받는다
        if (!pt) return;
        const out = { t: 'party', k: 'xp', from: p.id, x: Math.round(clamp(num(m.x), 0, 1e9)), lv: Math.round(clamp(num(m.lv), 1, 1000)) };
        for (const id of pt.members) if (id !== p.id) { const q = room.get(id); if (q) send(q.ws, out); }
      } else if (k === 'ginv') { // 길드 초대 (가입 코드 전달)
        const q = room.get(num(m.to));
        if (q && q !== p) send(q.ws, { t: 'party', k: 'ginv', from: p.id, name: p.name, code: word(m.code, 8), gname: safeText(m.gname, 14) });
      }
      break;
    }
    case 'report': { // 신고: Render 로그에 남긴다 (신고당한 사람의 최근 채팅 10줄)
      if (!allow(p, 'report', 1)) return;
      const q = channels.get(p.channel)?.get(num(m.id));
      if (q) console.log('[신고]', JSON.stringify({ at: new Date().toISOString(), ch: p.channel, from: p.name, target: q.name, recent: q.recent || [] }));
      break;
    }
    case 'voice': // 마이크 켬/끔 알림
      if (!allow(p, 'voice', 4)) return;
      broadcast(p, { t: 'voice', id: p.id, on: !!m.on });
      break;
    case 'admauth': { // 12-16 관리자라고 알림 → 게임 저장소에 확인
      if (!allow(p, 'admauth', 1)) return;
      const sec = str(m.sec, 128), user = str(m.user, 40), tok = str(m.tok, 128);
      verifyAdmin(sec, user, tok).then((ok) => {
        p.admin = ok;
        p.admCred = ok ? { p_secret: sec, p_user: user, p_token: tok } : null;
        send(p.ws, { t: 'admr', k: 'auth', ok });
        if (ok) sendWho();
        console.log(`[관리자 확인] ${p.name}: ${ok ? '맞음' : '아님'}`);
      });
      break;
    }
    case 'adm': { // 관리자 → 플레이어 (레벨·아이템·직업·정지)
      if (!p.admin) return send(p.ws, { t: 'admr', k: 'err', msg: '서버가 아직 관리자로 확인하지 않았어요' });
      if (!allow(p, 'adm', 8)) return;
      const k = str(m.k, 8);
      const q = findPlayer(num(m.to)); // 관리자는 다른 서버(1·2·3) 사람도 관리할 수 있다
      if (!q || q === p) return send(p.ws, { t: 'admr', k: 'err', msg: '그 사람이 지금 접속해 있지 않아요' });
      const out = { t: 'adm', k, by: p.name, from: p.id };
      let msg = '';
      if (k === 'lv') { out.n = Math.round(clamp(num(m.n), -1000, 1000)); if (!out.n) return; msg = `${q.name}님 레벨 ${out.n > 0 ? '+' : ''}${out.n}`; }
      else if (k === 'item') { out.item = cleanItem(m.item); if (!out.item) return; msg = `${q.name}님에게 「${out.item.name}」을(를) 줬어요`; }
      else if (k === 'take') { out.uid = str(m.uid, 40); if (!out.uid) return; msg = `${q.name}님의 아이템을 빼앗았어요`; }
      else if (k === 'inv') q.admInv = { from: p.id, at: Date.now() };
      else if (k === 'job') msg = `${q.name}님의 직업을 지웠어요 (초보자)`;
      else if (k === 'kick') {
        out.reason = safeText(m.reason, 40) || '관리자 추방';
        send(q.ws, out);
        send(p.ws, { t: 'admr', k: 'done', msg: `👢 ${q.name}님을 서버에서 추방했어요` });
        console.log(`[추방] ${p.name} → ${q.name}`);
        leave(q);
        return;
      } else if (k === 'mute') {
        const until = Math.max(0, Math.min(Date.now() + 7 * 864e5, num(m.until, 0)));
        q.mutedUntil = until;
        out.until = until;
        msg = until > Date.now() ? `🔇 ${q.name}님의 채팅을 금지했어요` : `🔊 ${q.name}님의 채팅 금지를 풀었어요`;
      } else if (k === 'tp') {
        out.x = clamp(num(m.x), -2000, 2000);
        out.y = clamp(num(m.y), -100, 500);
        out.z = clamp(num(m.z), -2000, 2000);
        out.area = str(m.area, 24) || 'overworld';
        msg = `✨ ${q.name}님을 (${Math.round(out.x)}, ${Math.round(out.z)})로 이동시켰어요`;
      } else if (k === 'ban') {
        const days = Math.max(1, Math.min(3650, Math.round(num(m.days, 7))));
        const until = Date.now() + days * 864e5;
        if (q.dev) bans.set('d:' + q.dev, until);
        if (q.acc) bans.set('u:' + q.acc, until);
        const label = days >= 365 ? '영구 차단' : `${days}일 정지`;
        console.log(`[정지] ${p.name} → ${q.name} ${label}`);
        sbRpc('ban_set', { ...p.admCred, p_dev: q.dev || `x${q.id}-${Date.now()}`, p_uname: q.acc, p_name: q.name, p_days: days })
          .then(() => send(p.ws, { t: 'admr', k: 'done', msg: `${q.name}님을 ${label}했어요` }))
          .catch((e) => send(p.ws, { t: 'admr', k: 'done', msg: `${q.name}님을 ${label}했어요 (게임 저장소 기록 실패: ${e.message})` }));
        kickBanned(q, until);
        return;
      } else return;
      send(q.ws, out);
      if (msg) send(p.ws, { t: 'admr', k: 'done', msg });
      console.log(`[관리자] ${p.name} → ${q.name}: ${k}`);
      break;
    }
    case 'admr': { // 플레이어 → 관리자 (빼앗을 아이템 고르기용 가방 목록)
      if (!allow(p, 'admr', 2)) return;
      const a = p.admInv, to = num(m.to);
      if (!a || a.from !== to || Date.now() - a.at > 15000) return;
      p.admInv = null;
      const q = findPlayer(to);
      if (!q?.admin) return;
      const items = (Array.isArray(m.items) ? m.items : []).slice(0, 150)
        .map((i) => (i && typeof i === 'object' ? { uid: str(i.uid, 40), name: safeText(i.name, 40), rarity: RARITY_OK.has(prim(i.rarity)) ? prim(i.rarity) : 'common', eq: i.eq ? 1 : 0 } : null))
        .filter((i) => i && i.uid);
      send(q.ws, { t: 'admr', k: 'inv', from: p.id, items });
      break;
    }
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
// IP당 동시 연결 수 제한 (Render는 프록시 뒤라 x-forwarded-for의 첫 값) (보안 S3)
const MAX_PER_IP = 5;
const ipCount = new Map();
// 운영자인 척하는 이름 막기 (보안 S6)
const RESERVED = ['시스템', '관리자', '운영자', '운영', '공지', 'gm', 'admin', 'system', 'mod', 'moderator', '난리법석'];
const reservedName = (n) => { const s = n.replace(/[\s._\-·]/g, '').toLowerCase(); return RESERVED.some((r) => s.includes(r)); };

wss.on('connection', (ws, req) => {
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  const n = (ipCount.get(ip) || 0) + 1;
  if (n > MAX_PER_IP) { ws.close(1008, 'too many'); return; }
  ipCount.set(ip, n);
  ws.on('close', () => { const c = (ipCount.get(ip) || 1) - 1; if (c <= 0) ipCount.delete(ip); else ipCount.set(ip, c); });
  // 15초 안에 서버에 들어오지 않으면 연결을 끊는다
  setTimeout(() => { if (!p.channel && ws.readyState === ws.OPEN) ws.terminate(); }, 15000);
  const p = { id: nextId++, ws, channel: null, name: '모험가', lv: 1, look: {}, s: null, rate: {}, alive: true, duel: 0, invites: new Map(), hitAt: new Map(), lootAt: new Map(), party: 0, pinvites: new Map() };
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

// 예상하지 못한 오류가 나도 서버를 끄지 않고 기록만 남긴다
process.on('uncaughtException', (err) => console.error('[오류]', err?.message));
process.on('unhandledRejection', (err) => console.error('[오류]', err?.message || err));

server.listen(PORT, () => console.log(`[난리법석 서버] 포트 ${PORT}에서 대기 중`));

'use strict';

const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const DB_FILE = path.join(DATA_DIR, 'db.json');

const DEFAULT_DB = {
  users: {},       // playerId -> { id, name, passHash, passSalt, hero, coins, aura, xp, level, rp, wins, matches, kills, friends: [], incoming: [], outgoing: [], createdAt, lastSeen }
  byName: {},      // lowerName -> playerId
  sessions: {}     // tokenHash -> { playerId, createdAt }
};

let state = structuredClone(DEFAULT_DB);
let saveTimer = null;

function ensureDir() {
  if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });
}

function load() {
  ensureDir();
  if (fs.existsSync(DB_FILE)) {
    try {
      const raw = JSON.parse(fs.readFileSync(DB_FILE, 'utf8'));
      state = {
        users: raw.users || {},
        byName: raw.byName || {},
        sessions: raw.sessions || {}
      };
    } catch (err) {
      console.error('[DB] Failed to read db.json, starting fresh:', err.message);
      state = structuredClone(DEFAULT_DB);
    }
  } else {
    persistNow();
  }
}

function persistNow() {
  ensureDir();
  const tmp = DB_FILE + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(state, null, 2), 'utf8');
  fs.renameSync(tmp, DB_FILE);
}

function scheduleSave() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    try { persistNow(); } catch (err) { console.error('[DB] Save error:', err.message); }
  }, 150);
}

function hashToken(token) {
  return crypto.createHash('sha256').update(String(token)).digest('hex');
}

function hashPassword(password, salt) {
  return crypto.scryptSync(String(password), salt, 32).toString('hex');
}

function makePlayerId() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  for (let tries = 0; tries < 200; tries++) {
    let code = 'AS-';
    for (let i = 0; i < 6; i++) code += chars[crypto.randomInt(chars.length)];
    if (!state.users[code]) return code;
  }
  return 'AS-' + crypto.randomBytes(4).toString('hex').toUpperCase();
}

function createUser({ name, password, hero = 1 }) {
  const cleanName = String(name || '').trim().slice(0, 18).replace(/[^\w\s-]/g, '');
  if (!cleanName || cleanName.length < 2) throw new Error('Name must be at least 2 characters');
  const key = cleanName.toLowerCase();
  if (state.byName[key]) throw new Error('Name already taken');

  const id = makePlayerId();
  const passSalt = password ? crypto.randomBytes(16).toString('hex') : null;
  const passHash = password ? hashPassword(password, passSalt) : null;

  const user = {
    id,
    name: cleanName,
    passHash,
    passSalt,
    hero: [0, 1, 2].includes(Number(hero)) ? Number(hero) : 1,
    coins: 0,
    aura: 0,
    xp: 0,
    level: 1,
    rp: 0,
    wins: 0,
    matches: 0,
    kills: 0,
    friends: [],
    incoming: [],
    outgoing: [],
    createdAt: Date.now(),
    lastSeen: Date.now()
  };

  state.users[id] = user;
  state.byName[key] = id;
  scheduleSave();
  return user;
}

function verifyPassword(user, password) {
  if (!user.passHash || !user.passSalt) return false;
  const actual = Buffer.from(hashPassword(password, user.passSalt), 'hex');
  const expected = Buffer.from(user.passHash, 'hex');
  if (actual.length !== expected.length) return false;
  return crypto.timingSafeEqual(actual, expected);
}

function issueSession(playerId) {
  const token = crypto.randomBytes(32).toString('hex');
  state.sessions[hashToken(token)] = { playerId, createdAt: Date.now() };
  scheduleSave();
  return token;
}

function resolveSession(token) {
  if (!token) return null;
  const entry = state.sessions[hashToken(token)];
  if (!entry) return null;
  return state.users[entry.playerId] || null;
}

function getUser(playerId) {
  return state.users[String(playerId || '').toUpperCase()] || null;
}

function findUserByName(name) {
  const id = state.byName[String(name || '').trim().toLowerCase()];
  return id ? state.users[id] || null : null;
}

function publicProfile(user) {
  return {
    id: user.id,
    name: user.name,
    hero: user.hero,
    coins: user.coins,
    aura: user.aura,
    xp: user.xp,
    level: user.level,
    rp: user.rp,
    wins: user.wins,
    matches: user.matches,
    kills: user.kills
  };
}

function saveProgress(user, { dc = 0, da = 0, dx = 0, drp = 0, won = false, kills = 0 }) {
  user.coins = Math.max(0, user.coins + dc);
  user.aura = Math.max(0, user.aura + da);
  user.xp = Math.max(0, user.xp + dx);
  user.rp = Math.max(0, user.rp + drp);
  user.matches += 1;
  user.kills += kills;
  if (won) user.wins += 1;
  while (user.level < 100 && user.xp >= 90 + Math.floor(user.level * 24)) {
    user.xp -= 90 + Math.floor(user.level * 24);
    user.level += 1;
  }
  user.lastSeen = Date.now();
  scheduleSave();
}

function touchUser(user) {
  user.lastSeen = Date.now();
  scheduleSave();
}

function sendFriendRequest(fromUser, targetId) {
  const to = getUser(targetId);
  if (!to) throw new Error('Player ID not found');
  if (to.id === fromUser.id) throw new Error('Cannot add yourself');
  if (fromUser.friends.includes(to.id)) throw new Error('Already friends');
  if (fromUser.outgoing.includes(to.id)) throw new Error('Request already sent');
  if (fromUser.incoming.includes(to.id)) {
    return acceptFriendRequest(fromUser, to.id);
  }
  fromUser.outgoing.push(to.id);
  to.incoming.push(fromUser.id);
  scheduleSave();
  return { status: 'sent', target: to };
}

function acceptFriendRequest(user, fromId) {
  const other = getUser(fromId);
  if (!other) throw new Error('Player not found');
  user.incoming = user.incoming.filter(id => id !== other.id);
  other.outgoing = other.outgoing.filter(id => id !== user.id);
  if (!user.friends.includes(other.id)) user.friends.push(other.id);
  if (!other.friends.includes(user.id)) other.friends.push(user.id);
  scheduleSave();
  return { status: 'accepted', target: other };
}

function rejectFriendRequest(user, fromId) {
  const other = getUser(fromId);
  user.incoming = user.incoming.filter(id => id !== fromId);
  if (other) other.outgoing = other.outgoing.filter(id => id !== user.id);
  scheduleSave();
  return { status: 'rejected', target: other };
}

function removeFriend(user, friendId) {
  const other = getUser(friendId);
  user.friends = user.friends.filter(id => id !== friendId);
  if (other) other.friends = other.friends.filter(id => id !== user.id);
  scheduleSave();
  return { status: 'removed', target: other };
}

load();

module.exports = {
  createUser,
  verifyPassword,
  issueSession,
  resolveSession,
  getUser,
  findUserByName,
  publicProfile,
  saveProgress,
  touchUser,
  sendFriendRequest,
  acceptFriendRequest,
  rejectFriendRequest,
  removeFriend,
  persistNow
};

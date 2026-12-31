'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const db = require('./db');

const PORT = Number(process.env.PORT || 3000);
const PUBLIC_DIR = path.join(__dirname, 'public');

// Match & game constants (must match client world bounds L=210, max 50 real players)
const MAP_L = 210;
const MAX_PLAYERS = 50;
const MAX_PARTY_SIZE = 4;
const TICK_HZ = 20;
const RECONNECT_GRACE_MS = 15000;
const MATCH_START_COUNTDOWN_S = 10;

// Weapon stats mirrored server-side for authoritative anti-cheat hit validation
const GUNS = [
  { n: 'M4A1', mag: 30, cool: 0.11, dmg: 25, range: 70 },
  { n: 'AK-47', mag: 30, cool: 0.14, dmg: 31, range: 70 },
  { n: 'AWM', mag: 5, cool: 1.3, dmg: 150, range: 130 },
  { n: 'Desert Eagle', mag: 7, cool: 0.35, dmg: 48, range: 45 },
  { n: 'MP5', mag: 30, cool: 0.08, dmg: 19, range: 40 },
  { n: 'UMP45', mag: 25, cool: 0.1, dmg: 24, range: 42 },
  { n: 'M249', mag: 100, cool: 0.09, dmg: 23, range: 70 },
  { n: 'SKS', mag: 10, cool: 0.3, dmg: 55, range: 100 },
  { n: 'M590', mag: 6, cool: 0.8, dmg: 19, range: 22 },
  { n: 'M1887', mag: 2, cool: 0.45, dmg: 24, range: 18 },
  { n: 'SCAR-L', mag: 30, cool: 0.12, dmg: 27, range: 75 },
  { n: 'AUG A3', mag: 30, cool: 0.115, dmg: 28, range: 80 },
  { n: 'P90', mag: 50, cool: 0.065, dmg: 16, range: 36 },
  { n: 'Vector', mag: 25, cool: 0.055, dmg: 17, range: 32 },
  { n: 'Kar98k', mag: 5, cool: 1.05, dmg: 110, range: 120 },
  { n: 'R8 Revolver', mag: 6, cool: 0.55, dmg: 65, range: 55 },
  { n: 'Glock 18', mag: 20, cool: 0.09, dmg: 18, range: 35 },
  { n: 'S12K', mag: 10, cool: 0.32, dmg: 12, range: 26 },
  { n: 'FAMAS', mag: 25, cool: 0.085, dmg: 24, range: 72 },
  { n: 'Groza', mag: 30, cool: 0.1, dmg: 30, range: 66 },
  { n: 'VSS', mag: 10, cool: 0.22, dmg: 42, range: 105 },
  { n: 'Mini-14', mag: 20, cool: 0.19, dmg: 46, range: 110 },
  { n: 'UZI', mag: 32, cool: 0.05, dmg: 15, range: 30 },
  { n: 'SPAS-12', mag: 8, cool: 0.52, dmg: 16, range: 24 }
];

const ZONES = [
  [65, 45, 155, 3],
  [45, 40, 95, 5],
  [35, 30, 48, 9],
  [25, 25, 20, 14],
  [20, 20, 4, 22]
];

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.svg': 'image/svg+xml'
};

// Runtime registries
const clients = new Map();       // playerId -> { ws, user, partyId, roomId, queueMode, lastPing }
const parties = new Map();       // partyId -> { id, leaderId, members: [playerId], invites: Set<playerId> }
const queues = { solo: [], duo: [], squad: [] }; // entries: { partyId, memberIds, joinedAt }
const rooms = new Map();         // roomId -> MatchRoom

function send(ws, type, payload = {}) {
  if (!ws || ws.readyState !== 1) return;
  try { ws.send(JSON.stringify({ type, ...payload })); } catch (_) {}
}

function sendToPlayer(playerId, type, payload = {}) {
  const c = clients.get(playerId);
  if (c) send(c.ws, type, payload);
}

function broadcastRoom(room, type, payload = {}, exceptId = null) {
  for (const pid of room.players.keys()) {
    if (pid === exceptId) continue;
    sendToPlayer(pid, type, payload);
  }
}

function getOrCreateParty(playerId) {
  const c = clients.get(playerId);
  if (c && c.partyId && parties.has(c.partyId)) return parties.get(c.partyId);
  const id = 'P-' + crypto.randomBytes(4).toString('hex').toUpperCase();
  const party = { id, leaderId: playerId, members: [playerId], invites: new Set() };
  parties.set(id, party);
  if (c) c.partyId = id;
  return party;
}

function serializeParty(party) {
  return {
    id: party.id,
    leaderId: party.leaderId,
    maxSize: MAX_PARTY_SIZE,
    members: party.members.map(pid => {
      const u = db.getUser(pid);
      const cl = clients.get(pid);
      return {
        id: pid,
        name: u ? u.name : pid,
        hero: u ? u.hero : 1,
        online: !!cl,
        inMatch: !!(cl && cl.roomId)
      };
    })
  };
}

function broadcastParty(party) {
  const data = serializeParty(party);
  for (const pid of party.members) sendToPlayer(pid, 'party_update', { party: data });
}

function leaveParty(playerId) {
  const c = clients.get(playerId);
  if (!c || !c.partyId) return;
  const party = parties.get(c.partyId);
  c.partyId = null;
  if (!party) return;

  party.members = party.members.filter(id => id !== playerId);
  removeFromQueuesByParty(party.id);
  if (party.members.length === 0) {
    parties.delete(party.id);
  } else {
    if (party.leaderId === playerId) party.leaderId = party.members[0];
    broadcastParty(party);
  }
}

function serializeFriends(user) {
  const friends = user.friends.map(fid => {
    const fu = db.getUser(fid);
    if (!fu) return null;
    const fc = clients.get(fid);
    return {
      id: fu.id,
      name: fu.name,
      hero: fu.hero,
      level: fu.level,
      online: !!fc,
      inMatch: !!(fc && fc.roomId)
    };
  }).filter(Boolean);

  const incoming = user.incoming.map(fid => {
    const fu = db.getUser(fid);
    return fu ? { id: fu.id, name: fu.name, level: fu.level } : null;
  }).filter(Boolean);

  const outgoing = user.outgoing.map(fid => {
    const fu = db.getUser(fid);
    return fu ? { id: fu.id, name: fu.name, level: fu.level } : null;
  }).filter(Boolean);

  return { friends, incoming, outgoing };
}

function sendFriendsUpdate(playerId) {
  const user = db.getUser(playerId);
  if (!user) return;
  sendToPlayer(playerId, 'friends_update', serializeFriends(user));
}

function notifyFriendsPresence(playerId) {
  const user = db.getUser(playerId);
  if (!user) return;
  for (const fid of user.friends) {
    if (clients.has(fid)) sendFriendsUpdate(fid);
  }
}

function removeFromQueuesByParty(partyId) {
  for (const mode of ['solo', 'duo', 'squad']) {
    queues[mode] = queues[mode].filter(q => q.partyId !== partyId);
  }
}

function queuePlayerCount(mode) {
  return queues[mode].reduce((sum, q) => sum + q.memberIds.length, 0);
}

function broadcastQueueState(mode) {
  const count = queuePlayerCount(mode);
  const minStart = Number(process.env.MIN_PLAYERS_TO_START || (mode === 'solo' ? 2 : mode === 'duo' ? 2 : 4));
  for (const q of queues[mode]) {
    for (const pid of q.memberIds) {
      sendToPlayer(pid, 'queue_update', {
        mode,
        connected: count,
        maxPlayers: MAX_PLAYERS,
        minStart,
        status: count >= minStart ? 'starting' : 'waiting'
      });
    }
  }
}

// Authoritative Match Room (ZERO fake bots — strictly real connected players)
function createMatchRoom(mode, memberGroups) {
  const roomId = 'M-' + crypto.randomBytes(4).toString('hex').toUpperCase();
  const planeZ = (Math.random() - 0.5) * 110;
  const players = new Map();

  memberGroups.forEach((group, teamIdx) => {
    group.forEach(pid => {
      const u = db.getUser(pid);
      const cl = clients.get(pid);
      if (!u || !cl) return;
      cl.roomId = roomId;
      cl.queueMode = null;
      players.set(pid, {
        id: pid,
        name: u.name,
        hero: u.hero,
        teamId: teamIdx,
        x: -(MAP_L + 6),
        y: 62,
        z: planeZ,
        yaw: 0,
        pitch: 0,
        hp: 200,
        alive: true,
        phase: 'plane', // plane | dive | ground
        open: false,
        sit: false,
        prone: false,
        gun: -1,
        ammo: 0,
        kills: 0,
        lastShotAt: 0,
        lastMoveAt: Date.now(),
        disconnectedAt: null
      });
    });
  });

  const room = {
    id: roomId,
    mode,
    createdAt: Date.now(),
    state: 'active', // active | ended
    planeT: 0,
    planeZ,
    matchT: 600,
    zone: { x: 0, z: 0, r: 295, i: 0, t: 0, dmg: 2, from: { x: 0, z: 0, r: 295 }, next: null },
    players,
    doors: {},      // doorIndex -> bool
    lamps: {},      // roomIndex -> bool (true = on)
    cars: {},       // carIndex -> { x, y, z, h, v, driverId }
    pickedLoot: new Set()
  };

  nextZone(room);
  rooms.set(roomId, room);

  const roster = [...players.values()].map(p => ({
    id: p.id, name: p.name, hero: p.hero, teamId: p.teamId
  }));

  broadcastRoom(room, 'match_start', {
    roomId,
    mode,
    planeZ,
    maxPlayers: MAX_PLAYERS,
    playerCount: players.size,
    roster
  });

  console.log(`[MATCH] Started ${roomId} (${mode}) with ${players.size} REAL players`);
  return room;
}

function nextZone(room) {
  const s = ZONES[room.zone.i];
  if (!s) { room.zone.next = null; return; }
  const space = Math.max(0, Math.min(room.zone.r - s[2], 120)) * 0.6;
  const a = Math.random() * Math.PI * 2;
  const d = Math.random() * space;
  room.zone.from = { x: room.zone.x, z: room.zone.z, r: room.zone.r };
  room.zone.next = {
    x: Math.max(-110, Math.min(110, room.zone.x + Math.cos(a) * d)),
    z: Math.max(-110, Math.min(110, room.zone.z + Math.sin(a) * d)),
    r: s[2]
  };
  room.zone.t = 0;
}

function checkMatchEnd(room) {
  if (room.state !== 'active') return;
  const alivePlayers = [...room.players.values()].filter(p => p.alive);
  const aliveTeams = new Set(alivePlayers.map(p => p.teamId));

  if (room.players.size >= 2 && aliveTeams.size <= 1) {
    room.state = 'ended';
    const winTeam = aliveTeams.size === 1 ? [...aliveTeams][0] : -1;
    for (const p of room.players.values()) {
      const won = p.teamId === winTeam && p.alive;
      const u = db.getUser(p.id);
      if (u) {
        db.saveProgress(u, {
          dc: won ? 100 : 15 + p.kills * 10,
          da: won ? 25 : 4 + p.kills * 3,
          dx: won ? 120 : 25 + p.kills * 20,
          drp: won ? 60 : Math.max(-15, p.kills * 8 - 10),
          won,
          kills: p.kills
        });
      }
      sendToPlayer(p.id, 'match_end', {
        roomId: room.id,
        won,
        kills: p.kills,
        remaining: alivePlayers.length,
        profile: u ? db.publicProfile(u) : null
      });
      const cl = clients.get(p.id);
      if (cl) cl.roomId = null;
    }
    console.log(`[MATCH] Ended ${room.id} — winning team: ${winTeam}`);
    setTimeout(() => rooms.delete(room.id), 10000);
  }
}

function eliminatePlayer(room, victim, killer, reason) {
  if (!victim.alive) return;
  victim.alive = false;
  victim.hp = 0;
  if (killer && killer.id !== victim.id) killer.kills += 1;

  broadcastRoom(room, 'player_eliminated', {
    victimId: victim.id,
    victimName: victim.name,
    killerId: killer ? killer.id : null,
    killerName: killer ? killer.name : reason || 'Zone',
    aliveCount: [...room.players.values()].filter(p => p.alive).length
  });

  checkMatchEnd(room);
}

// Matchmaking scheduler (only matches real connected players, up to 50)
const countdownTimers = { solo: null, duo: null, squad: null };
function tryMatchmake(mode) {
  const minStart = Number(process.env.MIN_PLAYERS_TO_START || (mode === 'solo' ? 2 : mode === 'duo' ? 2 : 4));
  const total = queuePlayerCount(mode);
  broadcastQueueState(mode);

  if (total >= MAX_PLAYERS) {
    if (countdownTimers[mode]) { clearTimeout(countdownTimers[mode]); countdownTimers[mode] = null; }
    launchFromQueue(mode);
    return;
  }

  if (total >= minStart && !countdownTimers[mode]) {
    countdownTimers[mode] = setTimeout(() => {
      countdownTimers[mode] = null;
      if (queuePlayerCount(mode) >= minStart) launchFromQueue(mode);
    }, MATCH_START_COUNTDOWN_S * 1000);
  }
}

function launchFromQueue(mode) {
  const picked = [];
  let count = 0;
  const remaining = [];
  for (const q of queues[mode]) {
    if (count + q.memberIds.length <= MAX_PLAYERS) {
      picked.push(q.memberIds);
      count += q.memberIds.length;
    } else {
      remaining.push(q);
    }
  }
  queues[mode] = remaining;
  if (count >= 2) createMatchRoom(mode, picked);
}

// Authoritative 20 Hz simulation tick
let lastTick = Date.now();
setInterval(() => {
  const now = Date.now();
  const dt = Math.min(0.1, (now - lastTick) / 1000);
  lastTick = now;

  for (const room of rooms.values()) {
    if (room.state !== 'active') continue;
    room.planeT += dt;
    room.matchT = Math.max(0, room.matchT - dt);

    // Update safe zone
    const s = ZONES[room.zone.i];
    if (s && room.zone.next) {
      room.zone.t += dt;
      const k = Math.max(0, Math.min(1, (room.zone.t - s[0]) / s[1]));
      room.zone.x = room.zone.from.x + (room.zone.next.x - room.zone.from.x) * k;
      room.zone.z = room.zone.from.z + (room.zone.next.z - room.zone.from.z) * k;
      room.zone.r = room.zone.from.r + (room.zone.next.r - room.zone.from.r) * k;
      if (k > 0) room.zone.dmg = s[3];
      if (k >= 1) { room.zone.i += 1; nextZone(room); }
    }

    const px = -(MAP_L + 6) + room.planeT * 28;
    const playersOut = [];

    for (const p of room.players.values()) {
      // Handle reconnect grace timeout
      if (p.disconnectedAt && now - p.disconnectedAt > RECONNECT_GRACE_MS) {
        eliminatePlayer(room, p, null, 'Disconnected');
      }
      if (p.alive && p.phase === 'ground') {
        const dist = Math.hypot(p.x - room.zone.x, p.z - room.zone.z);
        if (dist > room.zone.r) {
          p.hp -= room.zone.dmg * dt;
          if (p.hp <= 0) eliminatePlayer(room, p, null, 'Safe Zone');
        }
      }
      playersOut.push({
        id: p.id,
        x: +p.x.toFixed(2),
        y: +p.y.toFixed(2),
        z: +p.z.toFixed(2),
        yaw: +p.yaw.toFixed(3),
        pitch: +p.pitch.toFixed(3),
        hp: Math.ceil(Math.max(0, p.hp)),
        alive: p.alive,
        phase: p.phase,
        open: p.open,
        sit: p.sit,
        prone: p.prone,
        gun: p.gun,
        kills: p.kills
      });
    }

    broadcastRoom(room, 'state', {
      t: now,
      planeX: +px.toFixed(2),
      planeZ: +room.planeZ.toFixed(2),
      matchT: Math.ceil(room.matchT),
      zone: {
        x: +room.zone.x.toFixed(2),
        z: +room.zone.z.toFixed(2),
        r: +room.zone.r.toFixed(2),
        i: room.zone.i,
        t: +room.zone.t.toFixed(1),
        next: room.zone.next
      },
      players: playersOut
    });
  }
}, 1000 / TICK_HZ);

// HTTP server serving static game files + health endpoint
const server = http.createServer((req, res) => {
  const urlPath = (req.url || '/').split('?')[0];
  if (urlPath === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      ok: true,
      onlinePlayers: clients.size,
      activeMatches: rooms.size,
      maxPlayersPerMatch: MAX_PLAYERS
    }));
    return;
  }

  let filePath = path.join(PUBLIC_DIR, urlPath === '/' ? 'index.html' : urlPath);
  if (!filePath.startsWith(PUBLIC_DIR)) {
    res.writeHead(403); res.end('Forbidden'); return;
  }
  if (!fs.existsSync(filePath) || fs.statSync(filePath).isDirectory()) {
    res.writeHead(404); res.end('Not found'); return;
  }
  const ext = path.extname(filePath);
  res.writeHead(200, { 'Content-Type': MIME[ext] || 'application/octet-stream' });
  fs.createReadStream(filePath).pipe(res);
});

const wss = new WebSocketServer({ server, maxPayload: 32 * 1024 });

function clamp(v, lo, hi) {
  return Math.max(lo, Math.min(hi, Number.isFinite(v) ? v : 0));
}

wss.on('connection', (ws) => {
  let authedId = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (_) { return; }
    if (!msg || typeof msg.type !== 'string') return;

    // Ping/pong for latency display
    if (msg.type === 'ping') {
      send(ws, 'pong', { ts: msg.ts });
      return;
    }

    // --- Authentication ---
    if (msg.type === 'auth_register' || msg.type === 'auth_guest') {
      try {
        const user = db.createUser({
          name: msg.name,
          password: msg.type === 'auth_register' ? msg.password : null,
          hero: msg.hero
        });
        const token = db.issueSession(user.id);
        attachClient(user, token);
      } catch (err) {
        send(ws, 'auth_error', { message: err.message });
      }
      return;
    }

    if (msg.type === 'auth_login') {
      const user = db.findUserByName(msg.name);
      if (!user || !db.verifyPassword(user, msg.password)) {
        send(ws, 'auth_error', { message: 'Invalid name or password' });
        return;
      }
      const token = db.issueSession(user.id);
      attachClient(user, token);
      return;
    }

    if (msg.type === 'auth_token') {
      const user = db.resolveSession(msg.token);
      if (!user) { send(ws, 'auth_error', { message: 'Session expired' }); return; }
      attachClient(user, msg.token);
      return;
    }

    if (!authedId) {
      send(ws, 'auth_error', { message: 'Please sign in first' });
      return;
    }

    const client = clients.get(authedId);
    const user = db.getUser(authedId);
    if (!client || !user) return;

    // --- Friends System ---
    if (msg.type === 'friend_add') {
      try {
        const res = db.sendFriendRequest(user, msg.targetId);
        sendFriendsUpdate(user.id);
        if (res.target) sendFriendsUpdate(res.target.id);
        send(ws, 'toast', { text: res.status === 'accepted' ? 'Friend added!' : 'Friend request sent!' });
      } catch (err) { send(ws, 'toast', { text: err.message }); }
      return;
    }
    if (msg.type === 'friend_accept') {
      try {
        const res = db.acceptFriendRequest(user, msg.fromId);
        sendFriendsUpdate(user.id);
        if (res.target) sendFriendsUpdate(res.target.id);
        send(ws, 'toast', { text: 'Friend request accepted!' });
      } catch (err) { send(ws, 'toast', { text: err.message }); }
      return;
    }
    if (msg.type === 'friend_reject') {
      const res = db.rejectFriendRequest(user, msg.fromId);
      sendFriendsUpdate(user.id);
      if (res.target) sendFriendsUpdate(res.target.id);
      return;
    }
    if (msg.type === 'friend_remove') {
      const res = db.removeFriend(user, msg.friendId);
      sendFriendsUpdate(user.id);
      if (res.target) sendFriendsUpdate(res.target.id);
      return;
    }

    // --- Party System (up to 4 players) ---
    if (msg.type === 'party_invite') {
      const targetId = String(msg.targetId || '').toUpperCase();
      if (!user.friends.includes(targetId)) { send(ws, 'toast', { text: 'Add as friend first' }); return; }
      const target = clients.get(targetId);
      if (!target) { send(ws, 'toast', { text: 'Friend is offline' }); return; }
      const party = getOrCreateParty(user.id);
      if (party.members.length >= MAX_PARTY_SIZE) { send(ws, 'toast', { text: 'Party is full (4/4)' }); return; }
      party.invites.add(targetId);
      sendToPlayer(targetId, 'party_invite_received', {
        partyId: party.id,
        fromId: user.id,
        fromName: user.name
      });
      broadcastParty(party);
      send(ws, 'toast', { text: `Invited ${target.user.name} to party` });
      return;
    }
    if (msg.type === 'party_accept') {
      const party = parties.get(msg.partyId);
      if (!party || !party.invites.has(user.id)) { send(ws, 'toast', { text: 'Invite expired' }); return; }
      if (party.members.length >= MAX_PARTY_SIZE) { send(ws, 'toast', { text: 'Party is full (4/4)' }); return; }
      leaveParty(user.id);
      party.invites.delete(user.id);
      party.members.push(user.id);
      client.partyId = party.id;
      broadcastParty(party);
      send(ws, 'toast', { text: 'Joined party!' });
      return;
    }
    if (msg.type === 'party_leave') {
      leaveParty(user.id);
      send(ws, 'party_update', { party: serializeParty(getOrCreateParty(user.id)) });
      return;
    }

    // --- Matchmaking ---
    if (msg.type === 'queue_join') {
      if (client.roomId) { send(ws, 'toast', { text: 'Already in a match' }); return; }
      const mode = ['solo', 'duo', 'squad'].includes(msg.mode) ? msg.mode : 'solo';
      const party = getOrCreateParty(user.id);
      if (party.leaderId !== user.id) { send(ws, 'toast', { text: 'Only party leader can start matchmaking' }); return; }
      if (mode === 'solo' && party.members.length > 1) { send(ws, 'toast', { text: 'Solo mode allows 1 player (switch to Duo/Squad)' }); return; }
      if (mode === 'duo' && party.members.length > 2) { send(ws, 'toast', { text: 'Duo mode allows up to 2 players' }); return; }
      removeFromQueuesByParty(party.id);
      queues[mode].push({ partyId: party.id, memberIds: [...party.members], joinedAt: Date.now() });
      party.members.forEach(pid => { const c = clients.get(pid); if (c) c.queueMode = mode; });
      tryMatchmake(mode);
      return;
    }
    if (msg.type === 'queue_leave') {
      const party = client.partyId ? parties.get(client.partyId) : null;
      if (party) {
        removeFromQueuesByParty(party.id);
        party.members.forEach(pid => {
          const c = clients.get(pid);
          if (c) { c.queueMode = null; send(c.ws, 'queue_left'); }
        });
      }
      return;
    }

    // --- In-Match Authoritative Actions ---
    const room = client.roomId ? rooms.get(client.roomId) : null;
    if (!room || room.state !== 'active') return;
    const p = room.players.get(user.id);
    if (!p) return;

    if (msg.type === 'leave_match') {
      eliminatePlayer(room, p, null, 'Left Match');
      client.roomId = null;
      send(ws, 'left_match');
      return;
    }

    if (!p.alive) return;

    if (msg.type === 'move') {
      const now = Date.now();
      const dt = Math.max(0.01, Math.min(0.5, (now - p.lastMoveAt) / 1000));
      p.lastMoveAt = now;
      const nx = clamp(msg.x, -MAP_L, MAP_L);
      const ny = clamp(msg.y, -4, 70);
      const nz = clamp(msg.z, -MAP_L, MAP_L);
      // Anti-cheat speed guard (generous allowance for parachute/jeep/slide/latency)
      const distXZ = Math.hypot(nx - p.x, nz - p.z);
      if (p.phase !== 'ground' || distXZ <= 36 * dt + 4) {
        p.x = nx; p.y = ny; p.z = nz;
      }
      p.yaw = clamp(msg.yaw, -10, 10);
      p.pitch = clamp(msg.pitch, -1.2, 1.2);
      if (['plane', 'dive', 'ground'].includes(msg.phase)) p.phase = msg.phase;
      p.open = !!msg.open;
      p.sit = !!msg.sit;
      p.prone = !!msg.prone;
      p.gun = Number.isInteger(msg.gun) && msg.gun >= -1 && msg.gun < GUNS.length ? msg.gun : -1;
      return;
    }

    if (msg.type === 'shoot') {
      const gi = Number(msg.gun);
      const G = GUNS[gi];
      if (!G) return;
      const now = Date.now();
      if (now - p.lastShotAt < G.cool * 750) return; // anti-cheat fire rate guard
      p.lastShotAt = now;

      broadcastRoom(room, 'shot', {
        id: p.id, gun: gi, x: p.x, y: p.y, z: p.z, yaw: p.yaw, pitch: p.pitch
      }, p.id);

      // Authoritative hit check if client reported a hit candidate
      if (msg.targetId && room.players.has(msg.targetId)) {
        const tgt = room.players.get(msg.targetId);
        if (tgt && tgt.alive && tgt.id !== p.id && tgt.teamId !== p.teamId && tgt.phase === 'ground') {
          const d = Math.hypot(tgt.x - p.x, tgt.z - p.z);
          if (d <= G.range + 4) {
            const head = !!msg.head;
            const dmg = head ? Math.round(G.dmg * 2.5) : G.dmg;
            tgt.hp -= dmg;
            sendToPlayer(p.id, 'hit_confirm', { targetId: tgt.id, dmg, head });
            sendToPlayer(tgt.id, 'damaged', { dmg, by: p.name });
            if (tgt.hp <= 0) eliminatePlayer(room, tgt, p, G.n);
          }
        }
      }
      return;
    }

    if (msg.type === 'reload') {
      broadcastRoom(room, 'reload', { id: p.id }, p.id);
      return;
    }

    if (msg.type === 'world_door') {
      const idx = Number(msg.idx);
      if (Number.isInteger(idx) && idx >= 0 && idx < 200) {
        room.doors[idx] = !!msg.open;
        broadcastRoom(room, 'world_door', { idx, open: room.doors[idx] }, p.id);
      }
      return;
    }

    if (msg.type === 'world_lamp') {
      const idx = Number(msg.idx);
      if (Number.isInteger(idx) && idx >= 0 && idx < 200) {
        room.lamps[idx] = !!msg.on;
        broadcastRoom(room, 'world_lamp', { idx, on: room.lamps[idx] }, p.id);
      }
      return;
    }

    if (msg.type === 'loot_take') {
      const lootKey = String(msg.lootKey || '');
      if (lootKey && !room.pickedLoot.has(lootKey)) {
        room.pickedLoot.add(lootKey);
        broadcastRoom(room, 'loot_removed', { lootKey }, p.id);
      }
      return;
    }

    if (msg.type === 'car_update') {
      const idx = Number(msg.idx);
      if (Number.isInteger(idx) && idx >= 0 && idx < 20) {
        room.cars[idx] = {
          x: clamp(msg.x, -MAP_L, MAP_L),
          y: clamp(msg.y, -4, 30),
          z: clamp(msg.z, -MAP_L, MAP_L),
          h: clamp(msg.h, -10, 10),
          v: clamp(msg.v, -30, 30),
          driverId: p.id
        };
        broadcastRoom(room, 'car_update', { idx, ...room.cars[idx] }, p.id);
      }
    }
  });

  ws.on('close', () => {
    if (!authedId) return;
    const cl = clients.get(authedId);
    if (!cl || cl.ws !== ws) return;

    // If in active match, keep slot for RECONNECT_GRACE_MS
    if (cl.roomId && rooms.has(cl.roomId)) {
      const r = rooms.get(cl.roomId);
      const p = r.players.get(authedId);
      if (p) p.disconnectedAt = Date.now();
    } else {
      leaveParty(authedId);
    }

    clients.delete(authedId);
    notifyFriendsPresence(authedId);
  });

  function attachClient(user, token) {
    authedId = user.id;
    const prev = clients.get(user.id);
    if (prev && prev.ws !== ws) {
      try { prev.ws.close(); } catch (_) {}
    }

    db.touchUser(user);
    const entry = {
      ws,
      user,
      partyId: prev ? prev.partyId : null,
      roomId: prev ? prev.roomId : null,
      queueMode: prev ? prev.queueMode : null
    };
    clients.set(user.id, entry);

    const party = getOrCreateParty(user.id);
    send(ws, 'auth_ok', {
      token,
      profile: db.publicProfile(user),
      friends: serializeFriends(user),
      party: serializeParty(party),
      maxPlayers: MAX_PLAYERS
    });

    // Restore player smoothly if reconnecting to an active match
    if (entry.roomId && rooms.has(entry.roomId)) {
      const r = rooms.get(entry.roomId);
      const p = r.players.get(user.id);
      if (p && p.alive) {
        p.disconnectedAt = null;
        send(ws, 'match_start', {
          roomId: r.id,
          mode: r.mode,
          planeZ: r.planeZ,
          maxPlayers: MAX_PLAYERS,
          playerCount: r.players.size,
          reconnected: true,
          roster: [...r.players.values()].map(x => ({ id: x.id, name: x.name, hero: x.hero, teamId: x.teamId }))
        });
      }
    }

    notifyFriendsPresence(user.id);
  }
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Aakhri Sipahi Online Server running on http://0.0.0.0:${PORT}`);
  console.log(`Max players per match: ${MAX_PLAYERS} | Real players only (no fake bots)`);
});

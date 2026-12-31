# Aakhri Sipahi — Online Multiplayer Server & Client

Real-time **50-player authoritative WebSocket multiplayer** upgrade for **Aakhri Sipahi**, preserving all existing 3D maps, river, bridges, 10 multi-floor buildings, elevators, door-side lamp switches, 24 weapons, realistic audio, characters, lobby, and mobile controls.

## Features Included
- **Authoritative WebSocket Server (`server.js`)**: Supports up to **50 real connected players** per match (zero fake bots used as online players).
- **Persistent Accounts & Friends Database (`db.js`)**: Atomic file-backed persistence (`data/db.json`) with salted `scrypt` password hashing and opaque SHA-256 hashed session tokens.
- **Friends System**: Unique Player ID (`AS-XXXXXX`), send/accept/reject friend requests, real-time online/offline status, remove friend.
- **Party System**: Up to **4 players**, real-time party invites, join/leave, party members stay together through matchmaking into the same match team.
- **Matchmaking**: `SOLO`, `DUO`, and `SQUAD` modes with real connected waiting-lobby count (`X/50`).
- **Live Match Sync (20 Hz)**: Plane jump, parachute landing, movement with interpolation, shooting, reloading, authoritative hit/damage/elimination checks, doors, room lamp switches, vehicles, loot pickups, shrinking safe zone, kill count, live remaining count, reconnect grace window (`15s`), and server-side Victory/Defeat rewards.

## Quick Start (Local PC / LAN Testing)
1. Install Node.js 18+
2. In this folder, run:
   ```bash
   npm install
   npm start
   ```
3. Open `http://localhost:3000` in your browser.
4. For testing on **multiple Android phones on the same Wi-Fi**:
   - Find your PC's local IP (e.g., `192.168.1.25`).
   - Open `http://192.168.1.25:3000` on each Android device.
   - Sign in as different players, copy Player IDs to add friends, invite to party, and tap **ONLINE PLAY**.

## Public Cloud Hosting (Render / Railway / VPS)
- Deploy this folder as a Node.js web service (`npm install`, start command `npm start`).
- Set environment variables:
  - `PORT` (provided automatically by most hosts)
  - `DATA_DIR` (persistent disk path so `data/db.json` survives restarts)
  - `MIN_PLAYERS_TO_START` (optional, default `2` for Solo/Duo, `4` for Squad)
- HTTPS/WSS is handled automatically by Render/Railway or an Nginx reverse proxy on a VPS.
- Never place private server secrets or database credentials in `public/index.html`.

## Testing Note
Because this package was built in an isolated environment without outbound internet, real cross-device internet testing has **not** been executed yet. Test with at least two separate devices against your running server before treating deployment as production-ready.

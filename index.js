/**
 * Baby Monitor Signaling Server
 * -------------------------------
 * Pairs a "camera" device and a "viewer" device using a shared room code,
 * then relays WebRTC signaling messages (offer/answer/ICE candidates) and
 * simple remote-control commands between them.
 *
 * This server does NOT touch, store, or forward video itself — once WebRTC
 * negotiation succeeds, video flows directly (or via your TURN server) and
 * never passes through this process. This server's only job is introducing
 * the two devices to each other and passing their messages back and forth.
 *
 * Notifications are the one exception: since they can arrive while the
 * viewer app isn't connected, each room keeps a short in-memory buffer
 * (last 50) so a reconnecting viewer can catch up on what it missed. This
 * buffer lives only in memory — it's cleared if the server restarts (free
 * hosting tiers do this on redeploys or after idle sleep), so it's a
 * short-term catch-up window, not permanent storage.
 *
 * Run: node index.js
 * Env: PORT (default 8080), PAIR_SECRET (shared pairing code, required)
 */

const WebSocket = require('ws');
const http = require('http');

const PORT = process.env.PORT || 8080;
const PAIR_SECRET = process.env.PAIR_SECRET; // set this! shared between both devices
const NOTIFICATION_BUFFER_SIZE = 50;

if (!PAIR_SECRET) {
  console.error('ERROR: set PAIR_SECRET env var to a long random string shared by both devices.');
  process.exit(1);
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('baby-monitor-signaling: ok');
});

const wss = new WebSocket.Server({ server });

// rooms: Map<roomCode, { camera: ws|null, viewer: ws|null, notificationBuffer: [] }>
const rooms = new Map();

function getRoom(code) {
  if (!rooms.has(code)) rooms.set(code, { camera: null, viewer: null, notificationBuffer: [] });
  return rooms.get(code);
}

function send(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
}

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    // First message from any client must be a "hello" to join a room.
    if (msg.type === 'hello') {
      if (msg.secret !== PAIR_SECRET) {
        send(ws, { type: 'error', reason: 'bad_secret' });
        ws.close();
        return;
      }
      if (msg.role !== 'camera' && msg.role !== 'viewer') {
        send(ws, { type: 'error', reason: 'bad_role' });
        ws.close();
        return;
      }
      const room = getRoom(msg.room || 'default');
      ws.room = msg.room || 'default';
      ws.role = msg.role;

      // Replace any stale connection for this role
      if (room[msg.role] && room[msg.role] !== ws) {
        try { room[msg.role].close(); } catch {}
      }
      room[msg.role] = ws;

      send(ws, { type: 'hello-ack' });

      // Let each side know if the other is currently connected
      const other = msg.role === 'camera' ? room.viewer : room.camera;
      send(ws, { type: 'peer-status', connected: !!other });
      if (other) send(other, { type: 'peer-status', connected: true });

      // A reconnecting viewer gets caught up on whatever notifications it
      // missed while disconnected, instead of them just being lost.
      if (msg.role === 'viewer' && room.notificationBuffer.length > 0) {
        send(ws, { type: 'notification-backlog', items: room.notificationBuffer });
      }
      return;
    }

    if (!ws.room || !ws.role) return;
    const room = getRoom(ws.room);
    const other = ws.role === 'camera' ? room.viewer : room.camera;

    // Notifications are buffered regardless of whether the viewer is
    // currently connected, so they're not simply lost if nobody's looking
    // at the moment they arrive.
    if (msg.type === 'notification') {
      room.notificationBuffer.push(msg);
      if (room.notificationBuffer.length > NOTIFICATION_BUFFER_SIZE) {
        room.notificationBuffer.shift();
      }
    }

    // All other messages: relay to the other peer in the same room.
    if (!other) {
      if (msg.type !== 'notification') {
        send(ws, { type: 'error', reason: 'peer_offline' });
      }
      return;
    }

    // Relayed message types: offer, answer, ice-candidate, command, status,
    // notification, location, screen-frame, screen-error
    send(other, msg);
  });

  ws.on('close', () => {
    if (!ws.room || !ws.role) return;
    const room = getRoom(ws.room);
    if (room[ws.role] === ws) {
      room[ws.role] = null;
      const other = ws.role === 'camera' ? room.viewer : room.camera;
      send(other, { type: 'peer-status', connected: false });
    }
  });
});

// Keepalive ping so dead cellular connections get cleaned up
const interval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

wss.on('close', () => clearInterval(interval));

server.listen(PORT, () => {
  console.log(`Signaling server listening on :${PORT}`);
});

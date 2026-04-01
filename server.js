const WebSocket = require("ws");

const PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: PORT });

// rooms[roomCode] = [ws1, ws2]
const rooms = {};

console.log(`YTMusic Jam server running on port ${PORT}`);

wss.on("connection", (ws) => {
  ws.roomCode = null;
  ws.isAlive = true;

  ws.on("pong", () => { ws.isAlive = true; });

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    // --- JOIN ROOM ---
    if (msg.type === "join") {
      const code = String(msg.room).toUpperCase().trim();
      if (!code || code.length < 4) {
        ws.send(JSON.stringify({ type: "error", message: "Invalid room code" }));
        return;
      }

      // Leave previous room if any
      if (ws.roomCode) leaveRoom(ws);

      ws.roomCode = code;
      if (!rooms[code]) rooms[code] = [];

      // Max 2 users per room
      if (rooms[code].length >= 2) {
        ws.send(JSON.stringify({ type: "error", message: "Room is full (max 2 users)" }));
        ws.roomCode = null;
        return;
      }

      rooms[code].push(ws);
      const count = rooms[code].length;

      ws.send(JSON.stringify({ type: "joined", room: code, peers: count }));

      // Notify the other user that someone joined
      if (count === 2) {
        broadcast(code, ws, { type: "peer_joined" });
      }
      console.log(`Room ${code}: ${count}/2 users`);
      return;
    }

    // --- SYNC COMMANDS (must be in a room) ---
    if (!ws.roomCode) {
      ws.send(JSON.stringify({ type: "error", message: "Join a room first" }));
      return;
    }

    // Forward sync events to the other peer
    const allowed = ["play", "pause", "seek", "song_change", "volume", "ping"];
    if (allowed.includes(msg.type)) {
      broadcast(ws.roomCode, ws, msg);
    }
  });

  ws.on("close", () => leaveRoom(ws));
  ws.on("error", () => leaveRoom(ws));
});

function broadcast(roomCode, sender, msg) {
  const room = rooms[roomCode];
  if (!room) return;
  const data = JSON.stringify(msg);
  room.forEach((client) => {
    if (client !== sender && client.readyState === WebSocket.OPEN) {
      client.send(data);
    }
  });
}

function leaveRoom(ws) {
  const code = ws.roomCode;
  if (!code || !rooms[code]) return;
  rooms[code] = rooms[code].filter((c) => c !== ws);
  if (rooms[code].length === 0) {
    delete rooms[code];
    console.log(`Room ${code} deleted (empty)`);
  } else {
    broadcast(code, ws, { type: "peer_left" });
    console.log(`Room ${code}: 1/2 users remaining`);
  }
  ws.roomCode = null;
}

// Heartbeat — drop dead connections every 30s
const heartbeat = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) { ws.terminate(); return; }
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

wss.on("close", () => clearInterval(heartbeat));

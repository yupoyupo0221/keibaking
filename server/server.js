const WebSocket = require("ws");
const port = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port });

// roomCode -> Set<WebSocket>
const rooms = new Map();

wss.on("connection", (ws) => {
  ws.roomCode = null;

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (msg.type === "JOIN_ROOM" && msg.roomCode) {
      if (ws.roomCode && rooms.has(ws.roomCode)) {
        rooms.get(ws.roomCode).delete(ws);
      }
      ws.roomCode = String(msg.roomCode);
      if (!rooms.has(ws.roomCode)) {
        rooms.set(ws.roomCode, new Set());
      }
      rooms.get(ws.roomCode).add(ws);
      return;
    }

    // 同じルームの他メンバーへ転送
    if (ws.roomCode && rooms.has(ws.roomCode)) {
      for (const client of rooms.get(ws.roomCode)) {
        if (client !== ws && client.readyState === WebSocket.OPEN) {
          client.send(JSON.stringify(msg));
        }
      }
    }
  });

  ws.on("close", () => {
    if (ws.roomCode && rooms.has(ws.roomCode)) {
      rooms.get(ws.roomCode).delete(ws);
      if (rooms.get(ws.roomCode).size === 0) {
        rooms.delete(ws.roomCode);
      }
    }
  });
});

console.log(`WebSocket server running on port ${port}`);

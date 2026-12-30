const WebSocket = require("ws");
const PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: PORT });

const rooms = new Map();
let nextId = 1;

function getOrCreateRoom(code) {
  if (!rooms.has(code)) rooms.set(code, new Map());
  return rooms.get(code);
}

function broadcast(room, senderId, data, isBinary) {
  for (const [id, client] of room.entries()) {
    if (id !== senderId && client.readyState === WebSocket.OPEN) {
      client.send(data, { binary: isBinary });
    }
  }
}

wss.on("connection", (ws) => {
  const id = nextId++;
  let currentRoom = null;
  let currentCode = "";

  function leaveRoom() {
    if (!currentRoom) return;
    currentRoom.delete(id);
    broadcast(currentRoom, id, JSON.stringify({ t: "leave", id }), false);
    if (currentRoom.size === 0) rooms.delete(currentCode);
    currentRoom = null;
    currentCode = "";
  }

  ws.on("message", (msg, isBinary) => {
    if (isBinary) {
      if (!currentRoom) return;
      const buf = Buffer.allocUnsafe(4 + msg.length);
      buf.writeInt32LE(id, 0);
      msg.copy(buf, 4);
      broadcast(currentRoom, id, buf, true);
      return;
    }

    let data;
    try { data = JSON.parse(msg.toString()); } catch { return; }

    if (data.t === "join_public") {
      leaveRoom();
      let chosen = null;
      for (const [code, r] of rooms.entries()) {
        if (code.startsWith("PUB_") && r.size < 20) { chosen = code; break; }
      }
      if (!chosen) chosen = "PUB_" + Math.floor(100 + Math.random() * 900);
      currentCode = chosen;
      currentRoom = getOrCreateRoom(chosen);
      currentRoom.set(id, ws);
      ws.send(JSON.stringify({ t: "joined", id, code: chosen, peers: [...currentRoom.keys()] }));
      broadcast(currentRoom, id, JSON.stringify({ t: "join", id }), false);
    } else if (data.t === "join_private" && data.code) {
      leaveRoom();
      const code = String(data.code).toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, 12);
      const r = getOrCreateRoom(code);
      if (r.size >= 20) { ws.send(JSON.stringify({ t: "full" })); return; }
      currentCode = code;
      currentRoom = r;
      currentRoom.set(id, ws);
      ws.send(JSON.stringify({ t: "joined", id, code, peers: [...currentRoom.keys()] }));
      broadcast(currentRoom, id, JSON.stringify({ t: "join", id }), false);
    } else if (data.t === "leave") {
      leaveRoom();
      ws.send(JSON.stringify({ t: "left" }));
    }
  });

  ws.on("close", leaveRoom);
});

console.log("Chased Unlimited-CCU Server running on port " + PORT);

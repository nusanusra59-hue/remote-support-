import http from "node:http";
import crypto from "node:crypto";
import path from "node:path";
import express from "express";
import { WebSocketServer } from "ws";

const app = express();
app.use(express.json({ limit: "16kb" }));

app.get("/health", (_req, res) => {
  res.json({ ok: true, service: "remote-support-server" });
});

app.get("/", (_req, res) => {
  res.sendFile(path.join(process.cwd(), "public", "index.html"));
});

app.get("/api/ice-config", (_req, res) => {
  const iceServers = [
    { urls: "stun:stun.l.google.com:19302" },
    { urls: "stun:stun1.l.google.com:19302" },
  ];
  if (process.env.TURN_URL) {
    iceServers.push({
      urls: process.env.TURN_URL,
      username: process.env.TURN_USER || "",
      credential: process.env.TURN_PASS || "",
    });
  }
  res.json({ iceServers });
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

// Active support rooms: code -> { host, viewer, createdAtMs }
const rooms = new Map();

function sendJson(ws, obj) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(obj));
  }
}

function generateUniqueCode() {
  for (let i = 0; i < 10; i++) {
    const code = String(crypto.randomInt(100000, 999999));
    if (!rooms.has(code)) return code;
  }
  return String(Date.now()).slice(-6);
}

function cleanupRoom(code, reason = "Session ended") {
  const room = rooms.get(code);
  if (!room) return;
  sendJson(room.host, { type: "session-ended", reason });
  sendJson(room.viewer, { type: "session-ended", reason });
  rooms.delete(code);
}

// Expire stale rooms after 30 minutes
setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms.entries()) {
    if (now - room.createdAtMs > 30 * 60 * 1000) {
      cleanupRoom(code, "Session expired (30 min limit)");
    }
  }
}, 60 * 1000);

wss.on("connection", (ws) => {
  ws.role = null;
  ws.roomCode = null;
  ws.badAttempts = 0;

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(String(raw));
    } catch {
      return;
    }

    const type = String(msg.type || "");
    if (type === "ping") {
      return sendJson(ws, { type: "pong" });
    }

    if (type === "create-room") {
      if (ws.roomCode) cleanupRoom(ws.roomCode, "Host started a new room");
      const code = generateUniqueCode();
      ws.role = "host";
      ws.roomCode = code;
      rooms.set(code, { host: ws, viewer: null, createdAtMs: Date.now() });
      return sendJson(ws, { type: "room-created", code });
    }

    if (type === "join-viewer") {
      const code = String(msg.code || "").replace(/\D/g, "").slice(0, 6);
      const room = rooms.get(code);
      if (!room || !room.host || room.host.readyState !== 1) {
        ws.badAttempts += 1;
        if (ws.badAttempts >= 10) {
          sendJson(ws, { type: "error", message: "Too many wrong codes. Reopen page." });
          ws.close();
          return;
        }
        return sendJson(ws, { type: "error", message: "Invalid or offline room code." });
      }
      if (room.viewer && room.viewer.readyState === 1) {
        return sendJson(ws, { type: "error", message: "Another helper is already connected." });
      }
      ws.role = "viewer";
      ws.roomCode = code;
      room.viewer = ws;
      sendJson(ws, { type: "joined", code });
      sendJson(room.host, { type: "viewer-joined" });
      return;
    }

    const room = ws.roomCode ? rooms.get(ws.roomCode) : null;
    if (!room) return;

    const peer = ws.role === "host" ? room.viewer : room.host;

    if (type === "offer" || type === "answer" || type === "ice") {
      return sendJson(peer, msg);
    }

    if (type === "chat") {
      const text = String(msg.text || "").trim().slice(0, 300);
      if (!text) return;
      const payload = { type: "chat", from: ws.role, text };
      sendJson(room.host, payload);
      sendJson(room.viewer, payload);
      return;
    }

    if (type === "stop-session") {
      cleanupRoom(ws.roomCode, `${ws.role === "host" ? "Sharer" : "Helper"} stopped sharing`);
    }
  });

  ws.on("close", () => {
    if (!ws.roomCode) return;
    const room = rooms.get(ws.roomCode);
    if (!room) return;
    if (ws.role === "host") {
      cleanupRoom(ws.roomCode, "Phone stopped sharing");
    } else if (ws.role === "viewer") {
      room.viewer = null;
      sendJson(room.host, { type: "viewer-left" });
    }
  });
});

const port = Number(process.env.PORT || 3000);
server.listen(port, () => {
  console.log(`Remote support signaling server listening on port ${port}`);
});

import express from 'express';
import cors from 'cors';
import { WebSocketServer } from 'ws';
import http from 'http';
import crypto from 'crypto';

const app = express();
app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 3000;

// In-memory room storage: roomId -> Map(sessionId -> ws)
const rooms = new Map();

// HTTP endpoint to check server status
app.get('/status', (req, res) => {
  res.json({
    service: 'WebRTC Signaling Server',
    version: '1.0',
    status: 'online',
    timestamp: new Date().toISOString()
  });
});

// Create HTTP server
const server = http.createServer(app);

// Attach WebSocket server
const wss = new WebSocketServer({ server, path: '/signal' });

wss.on('connection', (ws, req) => {
  const urlParams = new URLSearchParams(req.url.replace('/signal?', ''));
  const roomId = urlParams.get('roomId') || 'default';

  if (!rooms.has(roomId)) {
    rooms.set(roomId, new Map());
  }
  const roomSessions = rooms.get(roomId);

  const sessionId = crypto.randomUUID();
  roomSessions.set(sessionId, ws);

  console.log(`[Room: ${roomId}] Client connected: ${sessionId}`);
  ws.send(JSON.stringify({
    type: 'connected',
    sessionId,
    clientCount: roomSessions.size
  }));

  // Broadcast helper
  const broadcast = (message, exceptId = null) => {
    const msgStr = JSON.stringify(message);
    for (const [id, clientWs] of roomSessions.entries()) {
      if (id !== exceptId && clientWs.readyState === clientWs.OPEN) {
        clientWs.send(msgStr);
      }
    }
  };

  broadcast({ type: 'peer-joined', sessionId }, sessionId);

  ws.on('message', (msg) => {
    try {
      const data = JSON.parse(msg.toString());
      switch (data.type) {
        case 'offer':
        case 'answer':
        case 'ice-candidate':
          if (data.targetId && roomSessions.has(data.targetId)) {
            roomSessions.get(data.targetId).send(JSON.stringify({ ...data, senderId: sessionId }));
          } else {
            broadcast({ ...data, senderId: sessionId }, sessionId);
          }
          break;

        case 'join-room':
          ws.send(JSON.stringify({
            type: 'room-joined',
            roomId,
            peers: Array.from(roomSessions.keys()).filter(id => id !== sessionId)
          }));
          break;

        case 'ping':
          ws.send(JSON.stringify({ type: 'pong' }));
          break;

        default:
          ws.send(JSON.stringify({ type: 'error', message: 'Unknown message type' }));
      }
    } catch (err) {
      ws.send(JSON.stringify({ type: 'error', message: 'Invalid message format' }));
    }
  });

  ws.on('close', () => {
    console.log(`[Room: ${roomId}] Client disconnected: ${sessionId}`);
    roomSessions.delete(sessionId);
    broadcast({ type: 'peer-left', sessionId });
  });

  ws.on('error', (err) => {
    console.error(`[Room: ${roomId}] WebSocket error for ${sessionId}:`, err);
    roomSessions.delete(sessionId);
  });
});

// Start server
server.listen(PORT, () => {
  console.log(`WebRTC Signaling Server running on port ${PORT}`);
  console.log(`WebSocket endpoint: ws://localhost:${PORT}/signal?roomId=<roomId>`);
  console.log(`HTTP status endpoint: http://localhost:${PORT}/status`);
});

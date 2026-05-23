const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(express.static(path.join(__dirname, 'public')));
app.use(express.json());

const ICE_SERVERS = [
  { urls: 'stun:stun.l.google.com:19302' },
  { urls: 'stun:stun1.l.google.com:19302' },
  { urls: 'stun:stun2.l.google.com:19302' },
  { urls: 'stun:stun3.l.google.com:19302' },
  { urls: 'stun:stun4.l.google.com:19302' },
  { urls: 'stun:stun.ekiga.net' },
  { urls: 'stun:stun.ideasip.com' },
  { urls: 'stun:stun.schlund.de' },
  { urls: 'stun:stun.stunprotocol.org:3478' },
  { urls: 'stun:stun.voiparound.com' },
  { urls: 'stun:stun.voipbuster.com' },
  { urls: 'stun:stun.voipstunt.com' },
  { urls: 'stun:stun.voxgratia.org' },
  { urls: 'stun:stun.services.mozilla.com' },
  { urls: 'stun:stun01.sipphone.com' },
  { urls: 'stun:stun.softjoys.com' },
  { urls: 'stun:stun.xerl.com' }
];

app.get('/api/ice-config', (req, res) => {
  res.json({
    iceServers: ICE_SERVERS,
    iceTransportPolicy: 'all',
    bundlePolicy: 'max-bundle',
    rtcpMuxPolicy: 'require'
  });
});

const rooms = new Map();

function generateRoomId() {
  return Math.random().toString(36).substring(2, 8).toUpperCase();
}

function broadcastToRoom(roomId, message, excludeWs = null) {
  const room = rooms.get(roomId);
  if (!room) return;
  
  room.forEach(client => {
    if (client !== excludeWs && client.readyState === WebSocket.OPEN) {
      client.send(JSON.stringify(message));
    }
  });
}

wss.on('connection', (ws) => {
  let currentRoom = null;

  ws.on('message', (data) => {
    try {
      const message = JSON.parse(data);

      switch (message.type) {
        case 'create-room':
          const roomId = generateRoomId();
          rooms.set(roomId, new Set([ws]));
          currentRoom = roomId;
          ws.send(JSON.stringify({
            type: 'room-created',
            roomId: roomId
          }));
          break;

        case 'join-room':
          const joinRoomId = message.roomId;
          if (rooms.has(joinRoomId)) {
            const room = rooms.get(joinRoomId);
            if (room.size >= 2) {
              ws.send(JSON.stringify({
                type: 'error',
                message: '房间已满'
              }));
            } else {
              room.add(ws);
              currentRoom = joinRoomId;
              ws.send(JSON.stringify({
                type: 'room-joined',
                roomId: joinRoomId
              }));
              broadcastToRoom(joinRoomId, {
                type: 'user-joined',
                initiator: false
              }, ws);
              ws.send(JSON.stringify({
                type: 'user-joined',
                initiator: true
              }));
            }
          } else {
            ws.send(JSON.stringify({
              type: 'error',
              message: '房间不存在'
            }));
          }
          break;

        case 'offer':
          if (currentRoom) {
            broadcastToRoom(currentRoom, {
              type: 'offer',
              sdp: message.sdp
            }, ws);
          }
          break;

        case 'answer':
          if (currentRoom) {
            broadcastToRoom(currentRoom, {
              type: 'answer',
              sdp: message.sdp
            }, ws);
          }
          break;

        case 'ice-candidate':
          if (currentRoom) {
            broadcastToRoom(currentRoom, {
              type: 'ice-candidate',
              candidate: message.candidate
            }, ws);
          }
          break;
      }
    } catch (error) {
      console.error('Error parsing message:', error);
    }
  });

  ws.on('close', () => {
    if (currentRoom && rooms.has(currentRoom)) {
      const room = rooms.get(currentRoom);
      room.delete(ws);
      if (room.size === 0) {
        rooms.delete(currentRoom);
      } else {
        broadcastToRoom(currentRoom, {
          type: 'user-left'
        });
      }
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`服务器运行在 http://localhost:${PORT}`);
});

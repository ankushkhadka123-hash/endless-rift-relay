/**
 * Endless Rift - WebSocket Relay Server
 *
 * Routes Godot 4 MultiplayerPeerExtension binary packets and peer lifecycle
 * events between players in the same room.
 *
 * Binary packet wire format:
 *   Client -> Server: [int32LE targetPeer, uint8 mode, uint8 channel, ...payload]
 *   Server -> Client: [int32LE senderPeer, uint8 mode, uint8 channel, ...payload]
 */

const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 8080;

// room_code -> { host: ws, peers: Map<number, ws>, nextPeerId: number, meta: object }
const rooms = new Map();

const server = http.createServer((req, res) => {
  const reqUrl = new URL(req.url, `http://${req.headers.host}`);

  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  if (reqUrl.pathname === '/' || reqUrl.pathname === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      status: 'ok',
      service: 'Endless Rift Relay Server',
      active_rooms: rooms.size,
      time: new Date().toISOString()
    }));
    return;
  }

  if (reqUrl.pathname === '/room') {
    const code = (reqUrl.searchParams.get('code') || '').toUpperCase().trim();
    const roomData = rooms.get(code);
    if (!roomData || !roomData.host || roomData.host.readyState !== WebSocket.OPEN) {
      res.writeHead(404, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ error: 'Room not found or host offline' }));
      return;
    }
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      status: 'active',
      room: code,
      player_count: roomData.peers.size + 1,
      max_players: 5,
      meta: roomData.meta || {}
    }));
    return;
  }

  res.writeHead(404);
  res.end();
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const room = (url.searchParams.get('room') || '').toUpperCase().trim();
  const isHost = url.searchParams.get('host') === 'true';

  if (!room || !room.startsWith('RIFT-')) {
    ws.close(1008, 'Invalid Room Code');
    return;
  }

  let roomData = rooms.get(room);

  if (isHost) {
    if (roomData && roomData.host && roomData.host.readyState === WebSocket.OPEN) {
      ws.close(1008, 'Room Already Exists');
      return;
    }
    roomData = {
      host: ws,
      peers: new Map(),
      nextPeerId: 2,
      meta: {}
    };
    rooms.set(room, roomData);
    ws.peerId = 1;
    ws.room = room;
    console.log(`[Host Created] Room: ${room}`);

    sendControl(ws, { type: 'assigned_id', id: 1, isHost: true, peers: [] });
  } else {
    if (!roomData || !roomData.host || roomData.host.readyState !== WebSocket.OPEN) {
      ws.close(1008, 'Room Not Found');
      return;
    }

    if (roomData.peers.size >= 4) {
      ws.close(1008, 'Room Full (Max 5 Players)');
      return;
    }

    const assignedId = roomData.nextPeerId++;
    const existingPeers = [1, ...Array.from(roomData.peers.keys())];

    ws.peerId = assignedId;
    ws.room = room;
    roomData.peers.set(assignedId, ws);
    console.log(`[Player Joined] Room: ${room}, Peer: ${assignedId}`);

    // Inform new client of its ID and all currently connected peers (including host 1)
    sendControl(ws, {
      type: 'assigned_id',
      id: assignedId,
      isHost: false,
      peers: existingPeers
    });

    // Inform host and all existing peers that this player joined
    sendControl(roomData.host, { type: 'peer_connected', id: assignedId });
    for (const [pid, clientWs] of roomData.peers.entries()) {
      if (pid !== assignedId) {
        sendControl(clientWs, { type: 'peer_connected', id: assignedId });
      }
    }
  }

  ws.on('message', (data, isBinary) => {
    const curRoom = rooms.get(ws.room);
    if (!curRoom) return;

    if (!isBinary) {
      try {
        const msg = JSON.parse(data.toString());
        if (msg.type === 'ping') {
          sendControl(ws, { type: 'pong' });
        } else if (msg.type === 'kick' && ws.peerId === 1 && msg.id) {
          const targetWs = curRoom.peers.get(Number(msg.id));
          if (targetWs && targetWs.readyState === WebSocket.OPEN) {
            targetWs.close(1000, 'Kicked by host');
          }
        }
      } catch (e) {}
      return;
    }

    if (!Buffer.isBuffer(data) || data.length < 6) {
      return;
    }

    const targetPeer = data.readInt32LE(0);
    const out = Buffer.from(data);
    out.writeInt32LE(ws.peerId, 0);

    if (targetPeer === 0) {
      // Broadcast to all other peers in the room
      if (ws.peerId !== 1) {
        sendBinary(curRoom.host, out);
      }
      for (const [pid, clientWs] of curRoom.peers.entries()) {
        if (pid !== ws.peerId) {
          sendBinary(clientWs, out);
        }
      }
    } else if (targetPeer > 0) {
      // Unicast to a specific peer
      const dest = targetPeer === 1 ? curRoom.host : curRoom.peers.get(targetPeer);
      sendBinary(dest, out);
    } else {
      // Broadcast excluding -targetPeer
      const excludeId = -targetPeer;
      if (ws.peerId !== 1 && excludeId !== 1) {
        sendBinary(curRoom.host, out);
      }
      for (const [pid, clientWs] of curRoom.peers.entries()) {
        if (pid !== ws.peerId && pid !== excludeId) {
          sendBinary(clientWs, out);
        }
      }
    }
  });

  ws.on('close', () => {
    const curRoom = rooms.get(ws.room);
    if (!curRoom) return;

    if (ws.peerId === 1) {
      console.log(`[Host Left] Room: ${ws.room}`);
      for (const [, clientWs] of curRoom.peers.entries()) {
        if (clientWs.readyState === WebSocket.OPEN) {
          sendControl(clientWs, { type: 'host_disconnected' });
          clientWs.close(1000, 'Host closed room');
        }
      }
      rooms.delete(ws.room);
    } else {
      console.log(`[Player Left] Room: ${ws.room}, Peer: ${ws.peerId}`);
      curRoom.peers.delete(ws.peerId);
      sendControl(curRoom.host, { type: 'peer_disconnected', id: ws.peerId });
      for (const [, clientWs] of curRoom.peers.entries()) {
        sendControl(clientWs, { type: 'peer_disconnected', id: ws.peerId });
      }
    }
  });

  ws.on('error', (err) => {
    console.error(`[WS Error] Room: ${ws.room}, Peer: ${ws.peerId}:`, err.message);
  });
});

function sendControl(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function sendBinary(ws, buf) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(buf, { binary: true });
  }
}

server.listen(PORT, () => {
  console.log(`Endless Rift Relay Server listening on port ${PORT}`);
});

/**
 * Endless Rift - WebSocket Relay Server
 * 
 * Routes Godot multiplayer packets between players in the same room.
 * Compatible with Godot 4.x WebSocketMultiplayerPeer / WebSocketPeer.
 */

const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 8080;

// room_code -> { host: ws, peers: Map<number, ws>, nextPeerId: number }
const rooms = new Map();

const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      status: 'ok',
      service: 'Endless Rift Relay Server',
      active_rooms: rooms.size,
      time: new Date().toISOString()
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
    // If room already exists with active host, reject duplicate
    if (roomData && roomData.host && roomData.host.readyState === WebSocket.OPEN) {
      ws.close(1008, 'Room Already Exists');
      return;
    }
    roomData = {
      host: ws,
      peers: new Map(), // peer_id -> ws
      nextPeerId: 2     // 1 is reserved for host in Godot multiplayer
    };
    rooms.set(room, roomData);
    ws.peerId = 1;
    ws.room = room;
    console.log(`[Host Created] Room: ${room}`);

    // Send assignment handshake to host
    sendControl(ws, { type: 'assigned_id', id: 1, isHost: true });
  } else {
    // Joining client
    if (!roomData || !roomData.host || roomData.host.readyState !== WebSocket.OPEN) {
      ws.close(1008, 'Room Not Found');
      return;
    }

    if (roomData.peers.size >= 4) {
      ws.close(1008, 'Room Full (Max 5 Players)');
      return;
    }

    const assignedId = roomData.nextPeerId++;
    ws.peerId = assignedId;
    ws.room = room;
    roomData.peers.set(assignedId, ws);
    console.log(`[Player Joined] Room: ${room}, Peer: ${assignedId}`);

    // Inform client of their assigned Godot peer ID
    sendControl(ws, { type: 'assigned_id', id: assignedId, isHost: false });

    // Inform host that a client connected
    sendControl(roomData.host, { type: 'peer_connected', id: assignedId });
  }

  // Handle incoming binary packets and control messages
  ws.on('message', (data, isBinary) => {
    const curRoom = rooms.get(ws.room);
    if (!curRoom) return;

    if (!isBinary) {
      try {
        const msg = JSON.parse(data.toString());
        if (msg.type === 'ping') {
          ws.send(JSON.stringify({ type: 'pong' }));
        }
      } catch (e) {}
      return;
    }

    // Packet forwarding:
    // If host sends packet, check target peer or broadcast to all peers
    if (ws.peerId === 1) {
      for (const [peerId, clientWs] of curRoom.peers.entries()) {
        if (clientWs.readyState === WebSocket.OPEN) {
          clientWs.send(data, { binary: true });
        }
      }
    } else {
      // If client sends packet, forward to host
      if (curRoom.host && curRoom.host.readyState === WebSocket.OPEN) {
        curRoom.host.send(data, { binary: true });
      }
    }
  });

  ws.on('close', () => {
    const curRoom = rooms.get(ws.room);
    if (!curRoom) return;

    if (ws.peerId === 1) {
      // Host disconnected -> notify clients and destroy room
      console.log(`[Host Left] Room: ${ws.room}`);
      for (const [peerId, clientWs] of curRoom.peers.entries()) {
        if (clientWs.readyState === WebSocket.OPEN) {
          sendControl(clientWs, { type: 'host_disconnected' });
          clientWs.close();
        }
      }
      rooms.delete(ws.room);
    } else {
      // Client disconnected
      console.log(`[Player Left] Room: ${ws.room}, Peer: ${ws.peerId}`);
      curRoom.peers.delete(ws.peerId);
      if (curRoom.host && curRoom.host.readyState === WebSocket.OPEN) {
        sendControl(curRoom.host, { type: 'peer_disconnected', id: ws.peerId });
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

server.listen(PORT, () => {
  console.log(`Endless Rift Relay Server listening on port ${PORT}`);
});

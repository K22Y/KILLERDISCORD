/**
 * PULSE — Собственный сервер (Node.js)
 *
 * Что делает этот файл:
 * 1. Раздает ваш index.html (и другие файлы из текущей папки) по HTTP.
 * 2. Поднимает WebSocket-сервер для чата, списка участников в комнатах
 *    и обмена WebRTC-сигналами (голос + демонстрация экрана).
 *
 * Запуск:
 *   npm init -y
 *   npm install ws
 *   node server.js
 *
 * После запуска откройте: http://localhost:3000
 */

const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;

// Хранилище комнат в памяти: roomCode -> { members: Map<id, data>, messages: [] }
const rooms = new Map();

function getRoom(roomCode) {
  if (!rooms.has(roomCode)) {
    rooms.set(roomCode, {
      members: new Map(), // clientId -> { uid, name, muted, inVoice, streaming }
      messages: []        // [{ id, sender, text, time }]
    });
  }
  return rooms.get(roomCode);
}

// 1. Простой HTTP-сервер для раздачи index.html
const server = http.createServer((req, res) => {
  const safePath = req.url === '/' ? '/index.html' : req.url.split('?')[0];
  const filePath = path.join(__dirname, safePath);

  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('404 — Файл не найден');
      return;
    }

    const ext = path.extname(filePath).toLowerCase();
    const mimeTypes = {
      '.html': 'text/html; charset=utf-8',
      '.js': 'application/javascript; charset=utf-8',
      '.css': 'text/css; charset=utf-8',
      '.json': 'application/json; charset=utf-8',
      '.png': 'image/png',
      '.svg': 'image/svg+xml'
    };

    res.writeHead(200, { 'Content-Type': mimeTypes[ext] || 'application/octet-stream' });
    res.end(data);
  });
});

// 2. WebSocket-сервер поверх HTTP
const wss = new WebSocketServer({ server });

function sendJson(ws, payload) {
  if (ws.readyState === ws.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function broadcastToRoom(roomCode, payload, excludeClientId = null) {
  const room = rooms.get(roomCode);
  if (!room) return;
  for (const [cid, member] of room.members.entries()) {
    if (cid !== excludeClientId && member.ws) {
      sendJson(member.ws, payload);
    }
  }
}

function serializeMembers(room) {
  const obj = {};
  for (const [cid, member] of room.members.entries()) {
    obj[cid] = {
      uid: cid,
      name: member.name,
      muted: Boolean(member.muted),
      inVoice: Boolean(member.inVoice),
      streaming: Boolean(member.streaming)
    };
  }
  return obj;
}

wss.on('connection', (ws) => {
  const clientId = 'u_' + Math.random().toString(36).slice(2, 10);
  let currentRoom = null;

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    // Вход в комнату
    if (msg.type === 'join') {
      const roomCode = String(msg.roomCode || 'ROOM1').toUpperCase().replace(/[^A-Z0-9_-]/g, '');
      currentRoom = roomCode;
      const room = getRoom(roomCode);

      room.members.set(clientId, {
        uid: clientId,
        name: String(msg.name || 'Участник').slice(0, 24),
        muted: false,
        inVoice: false,
        streaming: false,
        ws
      });

      // Отправляем новому участнику его ID, список всех в комнате и историю сообщений
      sendJson(ws, {
        type: 'init',
        clientId,
        roomCode,
        members: serializeMembers(room),
        messages: room.messages.slice(-100)
      });

      // Оповещаем всех в комнате об обновлённом списке
      broadcastToRoom(roomCode, {
        type: 'members',
        members: serializeMembers(room)
      }, clientId);
      return;
    }

    if (!currentRoom) return;
    const room = rooms.get(currentRoom);
    if (!room) return;

    // Обновление статуса (мут, голосовой, стрим)
    if (msg.type === 'update') {
      const member = room.members.get(clientId);
      if (member) {
        if (typeof msg.muted === 'boolean') member.muted = msg.muted;
        if (typeof msg.inVoice === 'boolean') member.inVoice = msg.inVoice;
        if (typeof msg.streaming === 'boolean') member.streaming = msg.streaming;
        broadcastToRoom(currentRoom, {
          type: 'members',
          members: serializeMembers(room)
        });
      }
      return;
    }

    // Новое сообщение в чате
    if (msg.type === 'chat') {
      const member = room.members.get(clientId);
      const text = String(msg.text || '').trim().slice(0, 1000);
      if (!member || !text) return;

      const chatMessage = {
        id: Date.now() + '_' + Math.random().toString(36).slice(2, 6),
        sender: member.name,
        text,
        time: new Date().toLocaleTimeString('ru-RU', { hour: '2-digit', minute: '2-digit' })
      };

      room.messages.push(chatMessage);
      if (room.messages.length > 200) room.messages.shift();

      broadcastToRoom(currentRoom, {
        type: 'chat',
        message: chatMessage
      });
      return;
    }

    // Пересылка WebRTC-сигналов (offer / answer / ice) нужному участнику
    if (msg.type === 'signal' && msg.to) {
      const target = room.members.get(msg.to);
      if (target && target.ws) {
        sendJson(target.ws, {
          type: 'signal',
          from: clientId,
          payload: msg.payload
        });
      }
    }
  });

  ws.on('close', () => {
    if (!currentRoom) return;
    const room = rooms.get(currentRoom);
    if (!room) return;

    room.members.delete(clientId);
    broadcastToRoom(currentRoom, {
      type: 'members',
      members: serializeMembers(room)
    });
    broadcastToRoom(currentRoom, {
      type: 'peer-left',
      peerId: clientId
    });

    if (room.members.size === 0) {
      rooms.delete(currentRoom);
    }
  });
});

server.listen(PORT, () => {
  console.log(`PULSE сервер запущен: http://localhost:${PORT}`);
});
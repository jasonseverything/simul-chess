const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const { Chess } = require('chess.js');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { transports: ['websocket', 'polling'], pingInterval: 10000, pingTimeout: 5000, perMessageDeflate: false });

app.use(express.static('public'));
app.get('/health', (req, res) => {
  res.set('Cache-Control', 'no-store, no-cache, must-revalidate');
  res.status(200).json({
    status: 'ok',
    uptimeSec: Math.round(process.uptime()),
    rooms: rooms.size,
    online: activeBrowsers.size
  });
});

const MAX_BOARDS = 15;
const CHAT_TTL_MS = 5 * 60 * 1000;
const EMPTY_ROOM_TTL_MS = 3 * 60 * 1000;
let globalChatHistory = [];

const rooms = new Map(); // code -> room object
const socketRoomMap = new Map(); // socket.id -> room code
const activeBrowsers = new Set();
const chatCooldowns = new Map(); // socket.id -> { lastTs, lastText }

function generateRoomCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code = '';
  do {
    code = '';
    for (let i = 0; i < 6; i++) code += chars[Math.floor(Math.random() * chars.length)];
  } while (rooms.has(code));
  return code;
}

function createRoom({ title, isPublic, hostName }) {
  const code = generateRoomCode();
  const cleanHost = String(hostName || '').trim().slice(0, 15);
  const defaultTitle = cleanHost ? `${cleanHost}'s Arena` : `Arena #${code}`;
  const cleanTitle = String(title || '').trim().slice(0, 28) || defaultTitle;
  const room = {
    code,
    title: cleanTitle,
    isPublic: Boolean(isPublic),
    initialTimeSeconds: 300,
    matchStarted: false,
    boards: [],
    hostSocketId: null,
    proSocketId: null,
    proName: 'THE PRO',
    chatHistory: [],
    clients: new Set(),
    memberNames: new Map(), // socketId -> string
    bannedIds: new Set(),
    mutedChatIds: new Set(),
    mutedVoiceIds: new Set(),
    voicePeers: new Map(),
    emptySince: null
  };
  rooms.set(code, room);
  return room;
}

function createBoard(room, id, name, socketId) {
  return {
    id,
    chess: new Chess(),
    challengerName: name,
    challengerSocketId: socketId,
    whiteTime: room.initialTimeSeconds,
    blackTime: room.initialTimeSeconds,
    status: room.matchStarted ? 'In Progress' : 'Ready',
    gameOver: false,
    lastMove: null,
    drawOfferBy: null
  };
}

const legalMovesCache = new Map();
function getLegalMovesMap(chess) {
  const fen = chess.fen();
  if (legalMovesCache.has(fen)) return legalMovesCache.get(fen);
  const map = {};
  for (const m of chess.moves({ verbose: true })) {
    if (!map[m.from]) map[m.from] = [];
    if (!map[m.from].some(x => x.to === m.to)) {
      map[m.from].push({ to: m.to, captured: Boolean(m.captured), promotion: Boolean(m.promotion) });
    }
  }
  if (legalMovesCache.size > 250) legalMovesCache.clear();
  legalMovesCache.set(fen, map);
  return map;
}

function getCheckedSquare(chess) {
  if (!chess.inCheck()) return null;
  const turn = chess.turn();
  const grid = chess.board();
  for (let r = 0; r < 8; r++) {
    for (let c = 0; c < 8; c++) {
      const cell = grid[r][c];
      if (cell && cell.type === 'k' && cell.color === turn) return cell.square;
    }
  }
  return null;
}

function getPublicRoomState(room) {
  return {
    roomCode: room.code,
    roomTitle: room.title,
    isPublic: room.isPublic,
    matchStarted: room.matchStarted,
    maxBoards: MAX_BOARDS,
    hostId: room.hostSocketId,
    proTaken: room.proSocketId !== null,
    proName: room.proName,
    initialTimeSeconds: room.initialTimeSeconds,
    members: Array.from(room.clients).map(cid => {
      const board = room.boards.find(b => b.challengerSocketId === cid);
      const isPro = cid === room.proSocketId;
      const role = isPro ? 'pro' : (board ? 'challenger' : 'spectator');
      const name = isPro ? room.proName : (board ? board.challengerName : (room.memberNames.get(cid) || 'Guest'));
      return { id: cid, name, role, isHost: cid === room.hostSocketId, chatMuted: room.mutedChatIds.has(cid), voiceMuted: room.mutedVoiceIds.has(cid), boardId: board ? board.id : null };
    }),
    boards: room.boards.map(b => ({
      id: b.id,
      fen: b.chess.fen(),
      turn: b.chess.turn(),
      inCheck: b.chess.inCheck(),
      checkedSquare: getCheckedSquare(b.chess),
      challengerName: b.challengerName,
      whiteTime: b.whiteTime,
      blackTime: b.blackTime,
      status: b.status,
      gameOver: b.gameOver,
      lastMove: b.lastMove,
      drawOfferBy: b.drawOfferBy,
      legalMoves: b.gameOver ? {} : getLegalMovesMap(b.chess)
    }))
  };
}

function getPublicRoomsDirectory() {
  const list = [];
  for (const room of rooms.values()) {
    list.push({
      code: room.isPublic ? room.code : null,
      roomId: room.code,
      isPublic: room.isPublic,
      title: room.title,
      proTaken: room.proSocketId !== null,
      proName: room.proName,
      playerCount: room.boards.length,
      maxBoards: MAX_BOARDS,
      matchStarted: room.matchStarted,
      initialTimeSeconds: room.initialTimeSeconds,
      spectatorCount: room.clients.size
    });
  }
  return list;
}

function broadcastDirectory(tickerMsg) {
  io.emit('publicRoomsList', getPublicRoomsDirectory());
  io.emit('hubPulse', {
    onlineCount: activeBrowsers.size,
    roomCount: rooms.size,
    tickerMsg: tickerMsg || null
  });
}

function broadcastVoiceRoster(room) {
  const list = [];
  for (const [id, info] of room.voicePeers.entries()) {
    list.push({ id, name: info.name, roleTag: info.roleTag, speaking: Boolean(info.speaking) });
  }
  io.to(room.code).emit('voiceRoster', list);
}

function pruneChatHistory(room) {
  const cutoff = Date.now() - CHAT_TTL_MS;
  room.chatHistory = room.chatHistory.filter(m => (m.ts || 0) > cutoff);
}

function leaveCurrentRoom(socket) {
  const code = socketRoomMap.get(socket.id);
  if (!code) return;
  socketRoomMap.delete(socket.id);
  socket.leave(code);
  const room = rooms.get(code);
  if (!room) return;

  room.clients.delete(socket.id);
  room.memberNames.delete(socket.id);
  if (room.hostSocketId === socket.id) {
    const nextClient = room.clients.values().next().value || null;
    room.hostSocketId = nextClient;
  }
  if (room.voicePeers.delete(socket.id)) {
    socket.to(code).emit('voicePeerLeft', socket.id);
    broadcastVoiceRoster(room);
  }
  if (room.proSocketId === socket.id) {
    room.proSocketId = null;
    if (!room.matchStarted) room.proName = 'THE PRO';
  }
  if (!room.matchStarted) {
    const idx = room.boards.findIndex(b => b.challengerSocketId === socket.id);
    if (idx !== -1) {
      room.boards.splice(idx, 1);
      io.to(code).emit('rebuildBoards');
    }
  }
  if (room.clients.size === 0) {
    rooms.delete(code);
    broadcastDirectory();
    return;
  }
  io.to(code).emit('stateUpdate', getPublicRoomState(room));
  broadcastDirectory();
}

function enterRoom(socket, room, memberName) {
  if (room.bannedIds && room.bannedIds.has(socket.id)) {
    socket.emit('roomError', { message: 'You were removed from this Arena by the host.' });
    return;
  }
  leaveCurrentRoom(socket);
  const cleanMemberName = String(memberName || '').trim().slice(0, 18);
  if (cleanMemberName) {
    room.memberNames.set(socket.id, cleanMemberName);
  } else {
    let guestNum = 1;
    const existing = new Set(Array.from(room.memberNames.values()).map(n => n.toLowerCase()));
    while (existing.has(`guest #${guestNum}`)) guestNum++;
    room.memberNames.set(socket.id, `Guest #${guestNum}`);
  }
  room.emptySince = null;
  room.clients.add(socket.id);
  socketRoomMap.set(socket.id, room.code);
  socket.join(room.code);
  pruneChatHistory(room);
  socket.emit('roomJoined', { code: room.code, title: room.title, isPublic: room.isPublic });
  io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
  socket.emit('chatHistory', room.chatHistory);
  broadcastDirectory();
}

function isNameTakenInRoom(room, candidateName, excludeSocketId) {
  const target = String(candidateName || '').trim().toLowerCase();
  if (!target) return false;
  if (room.proSocketId && room.proSocketId !== excludeSocketId) {
    if (String(room.proName || '').trim().toLowerCase() === target) return true;
  }
  for (const b of room.boards) {
    if (b.challengerSocketId !== excludeSocketId) {
      if (String(b.challengerName || '').trim().toLowerCase() === target) return true;
    }
  }
  for (const [cid, mName] of room.memberNames.entries()) {
    if (cid !== excludeSocketId && room.clients.has(cid)) {
      if (String(mName || '').trim().toLowerCase() === target) return true;
    }
  }
  return false;
}

function getSocketRoom(socket) {
  const code = socketRoomMap.get(socket.id);
  return code ? rooms.get(code) : null;
}

// Master 1-second clock tick across all active rooms
setInterval(() => {
  for (const room of rooms.values()) {
    if (!room.matchStarted) continue;
    let updated = false;
    room.boards.forEach(b => {
      if (b.gameOver) return;
      if (b.chess.turn() === 'w') {
        b.whiteTime = Math.max(0, b.whiteTime - 1);
        if (b.whiteTime === 0) { b.gameOver = true; b.status = `${b.challengerName} wins on time!`; }
      } else {
        b.blackTime = Math.max(0, b.blackTime - 1);
        if (b.blackTime === 0) { b.gameOver = true; b.status = `${room.proName} wins on time!`; }
      }
      updated = true;
    });
    if (updated) io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
  }
}, 1000);

// Prune expired chat & empty rooms
setInterval(() => {
  const now = Date.now();
  let dirChanged = false;
  const gCutoff = Date.now() - CHAT_TTL_MS;
  globalChatHistory = globalChatHistory.filter(m => (m.ts || 0) > gCutoff);
  for (const [code, room] of rooms.entries()) {
    pruneChatHistory(room);
    if (room.clients.size === 0 && room.emptySince && now - room.emptySince >= EMPTY_ROOM_TTL_MS) {
      rooms.delete(code);
      dirChanged = true;
    }
  }
  if (dirChanged) broadcastDirectory();
}, 15000);

io.on('connection', (socket) => {
  socket.emit('publicRoomsList', getPublicRoomsDirectory());
  io.emit('hubPulse', { onlineCount: Math.max(1, activeBrowsers.size), roomCount: rooms.size, tickerMsg: null });
  const connCutoff = Date.now() - CHAT_TTL_MS;
  globalChatHistory = globalChatHistory.filter(m => (m.ts || 0) > connCutoff);
  socket.emit('globalChatHistory', globalChatHistory);

  socket.on('listPublicRooms', () => {
    socket.emit('publicRoomsList', getPublicRoomsDirectory());
  });

  socket.on('createRoom', ({ title, isPublic, name } = {}) => {
    const room = createRoom({ title, isPublic, hostName: name });
    room.hostSocketId = socket.id;
    enterRoom(socket, room, name);
    const hostLabel = String(name || 'Someone').trim() || 'Someone';
    broadcastDirectory(room.isPublic ? `🌐 ${hostLabel} opened a public Arena "${room.title}" (${room.code})` : `🔒 ${hostLabel} opened a private Arena`);
  });

  socket.on('joinRoomByCode', ({ code, expectedRoomId, name } = {}) => {
    const cleanCode = String(code || '').trim().toUpperCase().replace(/[^A-Z0-9]/g, '');
    if (expectedRoomId && cleanCode !== expectedRoomId) {
      socket.emit('roomError', { message: `Incorrect invite code for that private Arena.` });
      return;
    }
    const room = rooms.get(cleanCode);
    if (!room) {
      socket.emit('roomError', { message: `Arena "${cleanCode || '?'}" was not found or has expired.` });
      return;
    }
    if (name && isNameTakenInRoom(room, name, socket.id)) {
      socket.emit('roomError', { message: `The name "${String(name).trim()}" is already taken in this arena.` });
      return;
    }
    enterRoom(socket, room, name);
  });

  socket.on('setMemberName', ({ name } = {}) => {
    const room = getSocketRoom(socket);
    if (!room) return;
    const clean = String(name || '').trim().slice(0, 18);
    if (!clean) return;
    if (isNameTakenInRoom(room, clean, socket.id)) {
      leaveCurrentRoom(socket);
      socket.emit('roomError', { message: `The name "${clean}" is already taken in this arena.` });
      return;
    }
    room.memberNames.set(socket.id, clean);
    io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
  });

  socket.on('toggleRoomVisibility', () => {
    const room = getSocketRoom(socket);
    if (!room || socket.id !== room.hostSocketId) return;
    room.isPublic = !room.isPublic;
    io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
    broadcastDirectory(`🔥 Match started in "${room.title}" (${room.proName} vs ${room.boards.length} challengers)!`);
  });

  socket.on('kickMember', ({ targetId } = {}) => {
    const room = getSocketRoom(socket);
    if (!room || socket.id !== room.hostSocketId) return;
    if (!targetId || targetId === socket.id || !room.clients.has(targetId)) return;
    room.bannedIds.add(targetId);
    const targetSocket = io.sockets.sockets.get(targetId);
    if (targetSocket) {
      leaveCurrentRoom(targetSocket);
      targetSocket.emit('kickedFromRoom');
    } else {
      room.clients.delete(targetId);
      room.memberNames.delete(targetId);
      const bIdx = room.boards.findIndex(b => b.challengerSocketId === targetId);
      if (bIdx !== -1) {
        room.boards.splice(bIdx, 1);
        io.to(room.code).emit('rebuildBoards');
      }
      io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
      broadcastDirectory();
    }
  });

  socket.on('toggleMemberMute', ({ targetId, type } = {}) => {
    const room = getSocketRoom(socket);
    if (!room || socket.id !== room.hostSocketId) return;
    if (!targetId || targetId === socket.id || !room.clients.has(targetId)) return;

    if (type === 'chat') {
      if (room.mutedChatIds.has(targetId)) room.mutedChatIds.delete(targetId);
      else room.mutedChatIds.add(targetId);
    } else if (type === 'voice') {
      if (room.mutedVoiceIds.has(targetId)) {
        room.mutedVoiceIds.delete(targetId);
      } else {
        room.mutedVoiceIds.add(targetId);
        if (room.voicePeers.delete(targetId)) {
          io.to(room.code).emit('voicePeerLeft', targetId);
          broadcastVoiceRoster(room);
        }
        const targetSocket = io.sockets.sockets.get(targetId);
        if (targetSocket) {
          targetSocket.emit('voiceForceMuted', { message: '🔇 You were muted in voice chat by the host.' });
        }
      }
    }
    io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
  });

  socket.on('leaveRoom', () => {
    leaveCurrentRoom(socket);
    socket.emit('leftRoom');
    socket.emit('publicRoomsList', getPublicRoomsDirectory());
  });

  socket.on('joinPro', (data) => {
    const room = getSocketRoom(socket);
    if (!room || room.proSocketId !== null) return;
    const raw = data && data.name ? String(data.name) : '';
    const clean = raw.trim().slice(0, 15);
    if (!clean) return;
    if (isNameTakenInRoom(room, clean, socket.id)) {
      socket.emit('nameTakenInRoom', { message: `The name "${clean}" is already taken in this arena.` });
      return;
    }
    room.memberNames.set(socket.id, clean);
    room.proSocketId = socket.id;
    room.proName = clean;
    socket.emit('joinedPro');
    io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
    broadcastDirectory();
  });

  socket.on('joinSimul', ({ name } = {}) => {
    const room = getSocketRoom(socket);
    if (!room || room.matchStarted || room.boards.length >= MAX_BOARDS) return;
    const cleanName = String(name || '').trim().slice(0, 15);
    if (!cleanName) return;
    if (isNameTakenInRoom(room, cleanName, socket.id)) {
      socket.emit('nameTakenInRoom', { message: `The name "${cleanName}" is already taken in this arena.` });
      return;
    }
    room.memberNames.set(socket.id, cleanName);
    const boardId = room.boards.length;
    room.boards.push(createBoard(room, boardId, cleanName, socket.id));
    socket.emit('joinedBoard', { boardId });
    io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
    broadcastDirectory();
  });

  socket.on('setInitialTime', ({ minutes } = {}) => {
    const room = getSocketRoom(socket);
    if (!room || socket.id !== room.proSocketId || room.matchStarted) return;
    const mins = Math.max(1, Math.min(30, parseInt(minutes, 10) || 5));
    room.initialTimeSeconds = mins * 60;
    room.boards.forEach(b => {
      if (!b.gameOver) {
        b.whiteTime = room.initialTimeSeconds;
        b.blackTime = room.initialTimeSeconds;
      }
    });
    io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
    broadcastDirectory();
  });

  socket.on('startMatch', () => {
    const room = getSocketRoom(socket);
    if (!room || socket.id !== room.proSocketId) return;
    room.matchStarted = true;
    room.boards.forEach(b => { if (!b.gameOver) b.status = 'In Progress'; });
    io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
    broadcastDirectory();
  });

  socket.on('makeMove', ({ boardId, from, to, promotion, role } = {}) => {
    const room = getSocketRoom(socket);
    if (!room) return;
    const b = room.boards[boardId];
    if (!b || b.gameOver || !room.matchStarted) return;
    if (role === 'pro' && socket.id !== room.proSocketId) return;
    const turn = b.chess.turn();
    if ((role === 'pro' && turn !== 'w') || (role === 'challenger' && turn !== 'b')) return;
    const validPromo = ['q', 'r', 'b', 'n'].includes(promotion) ? promotion : 'q';
    try {
      const move = b.chess.move({ from, to, promotion: validPromo });
      if (!move) return;
      b.lastMove = { from, to, by: role, captured: Boolean(move.captured), check: b.chess.inCheck(), castle: move.flags.includes('k') || move.flags.includes('q'), promote: Boolean(move.promotion) };
      b.drawOfferBy = null;
      if (b.chess.isCheckmate()) {
        b.gameOver = true;
        b.status = turn === 'w' ? `${room.proName} wins by Checkmate!` : `${b.challengerName} wins by Checkmate!`;
      } else if (b.chess.isDraw()) {
        b.gameOver = true;
        b.status = 'Draw!';
      }
      io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
    } catch (e) {}
  });

  socket.on('resign', ({ boardId, role } = {}) => {
    const room = getSocketRoom(socket);
    if (!room) return;
    const b = room.boards[boardId];
    if (!b || b.gameOver || !room.matchStarted) return;
    if (role === 'pro' && socket.id !== room.proSocketId) return;
    b.gameOver = true;
    b.drawOfferBy = null;
    b.status = role === 'pro' ? `${b.challengerName} wins (${room.proName} resigned)` : `${room.proName} wins (${b.challengerName} resigned)`;
    io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
  });

  socket.on('offerOrAcceptDraw', ({ boardId, role } = {}) => {
    const room = getSocketRoom(socket);
    if (!room) return;
    const b = room.boards[boardId];
    if (!b || b.gameOver || !room.matchStarted) return;
    if (role === 'pro' && socket.id !== room.proSocketId) return;
    if (!b.drawOfferBy) { b.drawOfferBy = role; }
    else if (b.drawOfferBy !== role) { b.gameOver = true; b.drawOfferBy = null; b.status = 'Draw by agreement!'; }
    io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
  });

  socket.on('kickBoard', ({ boardId } = {}) => {
    const room = getSocketRoom(socket);
    if (!room || socket.id !== room.hostSocketId) return;
    const idx = room.boards.findIndex(b => b.id === boardId);
    if (idx === -1) return;
    const kicked = room.boards[idx];
    if (kicked.challengerSocketId) {
      io.to(kicked.challengerSocketId).emit('kickedToLobby');
    }
    room.boards.splice(idx, 1);
    io.to(room.code).emit('rebuildBoards');
    io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
    broadcastDirectory();
  });

  socket.on('chatMessage', ({ text, sender, roleTag, channel } = {}) => {
    const cleanText = String(text || '').trim().slice(0, 140);
    if (!cleanText) return;
    const now = Date.now();
    const prev = chatCooldowns.get(socket.id);
    if (prev && now - prev.lastTs < 1200) {
      socket.emit('chatRateLimited', { message: 'Slow down — please wait 1 second between messages.' });
      return;
    }
    if (prev && prev.lastText === cleanText && now - prev.lastTs < 4000) {
      socket.emit('chatRateLimited', { message: 'Duplicate message blocked.' });
      return;
    }
    chatCooldowns.set(socket.id, { lastTs: now, lastText: cleanText });
    const cleanSender = String(sender || '').trim().slice(0, 18);
    if (!cleanSender || cleanSender.toLowerCase() === 'spectator') return;
    const validTag = ['pro', 'challenger', 'spectator'].includes(roleTag) ? roleTag : 'spectator';
    const targetChannel = channel === 'global' ? 'global' : 'room';
    const msgObj = {
      id: Date.now() + Math.random(),
      channel: targetChannel,
      sender: cleanSender,
      roleTag: validTag,
      text: cleanText,
      ts: Date.now()
    };

    if (targetChannel === 'global') {
      const cutoff = Date.now() - CHAT_TTL_MS;
      globalChatHistory = globalChatHistory.filter(m => (m.ts || 0) > cutoff);
      globalChatHistory.push(msgObj);
      if (globalChatHistory.length > 100) globalChatHistory.shift();
      io.emit('globalChatBroadcast', msgObj);
      return;
    }

    const room = getSocketRoom(socket);
    if (!room) return;
    if (room.mutedChatIds.has(socket.id)) {
      socket.emit('chatRateLimited', { message: '🔇 You were muted in chat by the host.' });
      return;
    }
    room.memberNames.set(socket.id, cleanSender);
    pruneChatHistory(room);
    room.chatHistory.push(msgObj);
    if (room.chatHistory.length > 100) room.chatHistory.shift();
    io.to(room.code).emit('chatBroadcast', msgObj);
  });

  socket.on('voiceJoin', ({ name, roleTag } = {}) => {
    const room = getSocketRoom(socket);
    if (!room) return;
    if (room.mutedVoiceIds.has(socket.id)) {
      socket.emit('voiceForceMuted', { message: '🔇 You were muted in voice chat by the host.' });
      return;
    }
    const cleanName = String(name || '').trim().slice(0, 18);
    if (!cleanName) return;
    const validTag = ['pro', 'challenger', 'spectator'].includes(roleTag) ? roleTag : 'spectator';
    const existingIds = Array.from(room.voicePeers.keys()).filter(id => id !== socket.id);
    room.memberNames.set(socket.id, cleanName);
    room.voicePeers.set(socket.id, { name: cleanName, roleTag: validTag, speaking: false });
    socket.emit('voiceExistingPeers', existingIds);
    socket.to(room.code).emit('voicePeerJoined', socket.id);
    broadcastVoiceRoster(room);
  });

  socket.on('voiceSpeaking', ({ speaking } = {}) => {
    const room = getSocketRoom(socket);
    if (!room) return;
    const entry = room.voicePeers.get(socket.id);
    if (!entry) return;
    const nextState = Boolean(speaking);
    if (entry.speaking !== nextState) {
      entry.speaking = nextState;
      broadcastVoiceRoster(room);
    }
  });

  socket.on('voiceLeave', () => {
    const room = getSocketRoom(socket);
    if (!room) return;
    if (room.voicePeers.delete(socket.id)) {
      socket.to(room.code).emit('voicePeerLeft', socket.id);
      broadcastVoiceRoster(room);
    }
  });

  socket.on('voiceSignal', ({ to, signal } = {}) => {
    const room = getSocketRoom(socket);
    if (!room || !room.clients.has(to)) return;
    if (to && signal) {
      io.to(to).emit('voiceSignal', { from: socket.id, signal });
    }
  });

  socket.on('leavePro', () => {
    const room = getSocketRoom(socket);
    if (!room) return;
    if (socket.id === room.proSocketId && !room.matchStarted) {
      room.proSocketId = null;
      room.proName = 'THE PRO';
      io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
      broadcastDirectory();
    }
  });

  socket.on('leaveChallenger', ({ boardId } = {}) => {
    const room = getSocketRoom(socket);
    if (!room || room.matchStarted) return;
    const idx = room.boards.findIndex(b => b.id === boardId && (b.challengerSocketId === socket.id || b.challengerId === socket.id));
    if (idx === -1) return;
    room.boards.splice(idx, 1);
    io.to(room.code).emit('rebuildBoards');
    io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
    broadcastDirectory();
  });

  socket.on('resetAll', () => {
    const room = getSocketRoom(socket);
    if (!room || socket.id !== room.proSocketId) return;
    room.matchStarted = false;
    room.boards = [];
    room.proSocketId = null;
    room.proName = 'THE PRO';
    io.to(room.code).emit('forceLobby');
    io.to(room.code).emit('stateUpdate', getPublicRoomState(room));
    broadcastDirectory();
  });

  socket.on('clientHello', () => {
    activeBrowsers.add(socket.id);
    io.emit('hubPulse', { onlineCount: activeBrowsers.size, roomCount: rooms.size, tickerMsg: null });
  });

  socket.on('disconnect', () => {
    chatCooldowns.delete(socket.id);
    activeBrowsers.delete(socket.id);
    leaveCurrentRoom(socket);
    setImmediate(() => {
      io.emit('hubPulse', { onlineCount: activeBrowsers.size, roomCount: rooms.size, tickerMsg: null });
    });
  });
});

process.on('uncaughtException', (err) => {
  console.error('[Guard] Uncaught Exception:', err);
});

process.on('unhandledRejection', (reason) => {
  console.error('[Guard] Unhandled Rejection:', reason);
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Simul Chess Party Server running at http://localhost:${PORT}`));

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const { Chess } = require('chess.js');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static('public'));

let initialTimeSeconds = 300;
const MAX_BOARDS = 15;
let matchStarted = false;
let boards = [];
let proSocketId = null;
let proName = 'THE PRO';
let chatHistory = [];
const connectedClients = new Set();
const voicePeers = new Map(); // socketId -> { name, roleTag, speaking }

function createBoard(id, name, socketId) {
  return {
    id,
    chess: new Chess(),
    challengerName: name,
    challengerSocketId: socketId,
    whiteTime: initialTimeSeconds,
    blackTime: initialTimeSeconds,
    status: matchStarted ? 'In Progress' : 'Ready',
    gameOver: false,
    lastMove: null,
    drawOfferBy: null
  };
}

function getLegalMovesMap(chess) {
  const map = {};
  for (const m of chess.moves({ verbose: true })) {
    if (!map[m.from]) map[m.from] = [];
    if (!map[m.from].some(x => x.to === m.to)) {
      map[m.from].push({ to: m.to, captured: Boolean(m.captured), promotion: Boolean(m.promotion) });
    }
  }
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

function getPublicState() {
  return {
    matchStarted,
    maxBoards: MAX_BOARDS,
    proTaken: proSocketId !== null,
    proName,
    initialTimeSeconds,
    boards: boards.map(b => ({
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

setInterval(() => {
  if (!matchStarted) return;
  let updated = false;
  boards.forEach(b => {
    if (b.gameOver) return;
    if (b.chess.turn() === 'w') {
      b.whiteTime = Math.max(0, b.whiteTime - 1);
      if (b.whiteTime === 0) { b.gameOver = true; b.status = `${b.challengerName} wins on time!`; }
    } else {
      b.blackTime = Math.max(0, b.blackTime - 1);
      if (b.blackTime === 0) { b.gameOver = true; b.status = `${proName} wins on time!`; }
    }
    updated = true;
  });
  if (updated) io.emit('stateUpdate', getPublicState());
}, 1000);

const CHAT_TTL_MS = 5 * 60 * 1000;
function pruneChatHistory() {
  const cutoff = Date.now() - CHAT_TTL_MS;
  chatHistory = chatHistory.filter(m => (m.ts || 0) > cutoff);
}
setInterval(pruneChatHistory, 15000);

io.on('connection', (socket) => {
  connectedClients.add(socket.id);
  socket.emit('stateUpdate', getPublicState());
  pruneChatHistory();
  socket.emit('chatHistory', chatHistory);

  socket.on('joinPro', (data) => {
    if (proSocketId !== null) return;
    proSocketId = socket.id;
    const raw = data && data.name ? String(data.name) : '';
    proName = raw.trim().slice(0, 15) || 'THE PRO';
    socket.emit('joinedPro');
    io.emit('stateUpdate', getPublicState());
  });

  socket.on('joinSimul', ({ name }) => {
    if (matchStarted || boards.length >= MAX_BOARDS) return;
    const boardId = boards.length;
    const cleanName = (name || '').trim().slice(0, 15) || `Player ${boardId + 1}`;
    boards.push(createBoard(boardId, cleanName, socket.id));
    socket.emit('joinedBoard', { boardId });
    io.emit('stateUpdate', getPublicState());
  });

  socket.on('setInitialTime', ({ minutes }) => {
    if (socket.id !== proSocketId || matchStarted) return;
    const mins = Math.max(1, Math.min(30, parseInt(minutes, 10) || 5));
    initialTimeSeconds = mins * 60;
    boards.forEach(b => {
      if (!b.gameOver) {
        b.whiteTime = initialTimeSeconds;
        b.blackTime = initialTimeSeconds;
      }
    });
    io.emit('stateUpdate', getPublicState());
  });

  socket.on('startMatch', () => {
    if (socket.id !== proSocketId) return;
    matchStarted = true;
    boards.forEach(b => { if (!b.gameOver) b.status = 'In Progress'; });
    io.emit('stateUpdate', getPublicState());
  });

  socket.on('makeMove', ({ boardId, from, to, promotion, role }) => {
    const b = boards[boardId];
    if (!b || b.gameOver || !matchStarted) return;
    if (role === 'pro' && socket.id !== proSocketId) return;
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
        b.status = turn === 'w' ? `${proName} wins by Checkmate!` : `${b.challengerName} wins by Checkmate!`;
      } else if (b.chess.isDraw()) {
        b.gameOver = true;
        b.status = 'Draw!';
      }
      io.emit('stateUpdate', getPublicState());
    } catch (e) {}
  });

  socket.on('resign', ({ boardId, role }) => {
    const b = boards[boardId];
    if (!b || b.gameOver || !matchStarted) return;
    if (role === 'pro' && socket.id !== proSocketId) return;
    b.gameOver = true;
    b.drawOfferBy = null;
    b.status = role === 'pro' ? `${b.challengerName} wins (${proName} resigned)` : `${proName} wins (${b.challengerName} resigned)`;
    io.emit('stateUpdate', getPublicState());
  });

  socket.on('offerOrAcceptDraw', ({ boardId, role }) => {
    const b = boards[boardId];
    if (!b || b.gameOver || !matchStarted) return;
    if (role === 'pro' && socket.id !== proSocketId) return;
    if (!b.drawOfferBy) { b.drawOfferBy = role; }
    else if (b.drawOfferBy !== role) { b.gameOver = true; b.drawOfferBy = null; b.status = 'Draw by agreement!'; }
    io.emit('stateUpdate', getPublicState());
  });

  socket.on('kickBoard', ({ boardId }) => {
    if (socket.id !== proSocketId) return;
    const idx = boards.findIndex(b => b.id === boardId);
    if (idx === -1) return;
    const kicked = boards[idx];
    if (kicked.challengerSocketId) {
      io.to(kicked.challengerSocketId).emit('kickedToLobby');
    }
    boards.splice(idx, 1);
    io.emit('rebuildBoards');
    io.emit('stateUpdate', getPublicState());
  });

  socket.on('chatMessage', ({ text, sender, roleTag }) => {
    const cleanText = String(text || '').trim().slice(0, 140);
    if (!cleanText) return;
    const cleanSender = String(sender || '').trim().slice(0, 18);
    if (!cleanSender || cleanSender.toLowerCase() === 'spectator') return;
    const validTag = ['pro', 'challenger', 'spectator'].includes(roleTag) ? roleTag : 'spectator';
    const msgObj = {
      id: Date.now() + Math.random(),
      sender: cleanSender,
      roleTag: validTag,
      text: cleanText,
      ts: Date.now()
    };
    pruneChatHistory();
    chatHistory.push(msgObj);
    if (chatHistory.length > 100) chatHistory.shift();
    io.emit('chatBroadcast', msgObj);
  });

  function broadcastVoiceRoster() {
    const list = [];
    for (const [id, info] of voicePeers.entries()) {
      list.push({ id, name: info.name, roleTag: info.roleTag, speaking: Boolean(info.speaking) });
    }
    io.emit('voiceRoster', list);
  }

  socket.on('voiceJoin', ({ name, roleTag } = {}) => {
    const cleanName = String(name || '').trim().slice(0, 18);
    if (!cleanName) return;
    const validTag = ['pro', 'challenger', 'spectator'].includes(roleTag) ? roleTag : 'spectator';
    const existingIds = Array.from(voicePeers.keys()).filter(id => id !== socket.id);
    voicePeers.set(socket.id, { name: cleanName, roleTag: validTag, speaking: false });
    socket.emit('voiceExistingPeers', existingIds);
    socket.broadcast.emit('voicePeerJoined', socket.id);
    broadcastVoiceRoster();
  });

  socket.on('voiceSpeaking', ({ speaking } = {}) => {
    const entry = voicePeers.get(socket.id);
    if (!entry) return;
    const nextState = Boolean(speaking);
    if (entry.speaking !== nextState) {
      entry.speaking = nextState;
      broadcastVoiceRoster();
    }
  });

  socket.on('voiceLeave', () => {
    if (voicePeers.delete(socket.id)) {
      socket.broadcast.emit('voicePeerLeft', socket.id);
      broadcastVoiceRoster();
    }
  });

  socket.on('voiceSignal', ({ to, signal }) => {
    if (to && signal) {
      io.to(to).emit('voiceSignal', { from: socket.id, signal });
    }
  });

  socket.on('leavePro', () => {
    if (socket.id === proSocketId && !matchStarted) {
      proSocketId = null;
      proName = 'THE PRO';
      io.emit('stateUpdate', getPublicState());
    }
  });

  socket.on('leaveChallenger', ({ boardId } = {}) => {
    if (matchStarted) return;
    const idx = boards.findIndex(b => b.id === boardId && (b.challengerSocketId === socket.id || b.challengerId === socket.id));
    if (idx === -1) return;
    boards.splice(idx, 1);
    io.emit('rebuildBoards');
    io.emit('stateUpdate', getPublicState());
  });

  socket.on('resetAll', () => {
    if (socket.id !== proSocketId) return;
    matchStarted = false;
    boards = [];
    proSocketId = null;
    proName = 'THE PRO';
    io.emit('forceLobby');
    io.emit('stateUpdate', getPublicState());
  });

  socket.on('disconnect', () => {
    connectedClients.delete(socket.id);
    if (voicePeers.delete(socket.id)) { socket.broadcast.emit('voicePeerLeft', socket.id); broadcastVoiceRoster(); }
    if (socket.id === proSocketId) { proSocketId = null; io.emit('stateUpdate', getPublicState()); }
    if (connectedClients.size === 0) {
      chatHistory = [];
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Simul Chess running at http://localhost:${PORT}`));

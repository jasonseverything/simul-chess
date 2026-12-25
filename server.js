const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const { Chess } = require('chess.js');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static('public'));

const INITIAL_TIME = 300; // 5 minutes in seconds
const MAX_BOARDS = 15;
let matchStarted = false;
let boards = [];

function createBoard(id, name, socketId) {
  return {
    id,
    chess: new Chess(),
    challengerName: name,
    challengerSocketId: socketId,
    whiteTime: INITIAL_TIME,
    blackTime: INITIAL_TIME,
    status: matchStarted ? 'In Progress' : 'Ready',
    gameOver: false,
    lastMove: null,
    drawOfferBy: null // 'pro' or 'challenger'
  };
}

function getPublicState() {
  return {
    matchStarted,
    maxBoards: MAX_BOARDS,
    boards: boards.map(b => ({
      id: b.id,
      fen: b.chess.fen(),
      turn: b.chess.turn(),
      challengerName: b.challengerName,
      whiteTime: b.whiteTime,
      blackTime: b.blackTime,
      status: b.status,
      gameOver: b.gameOver,
      lastMove: b.lastMove,
      drawOfferBy: b.drawOfferBy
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
      if (b.whiteTime === 0) {
        b.gameOver = true;
        b.status = `${b.challengerName} wins on time!`;
      }
    } else {
      b.blackTime = Math.max(0, b.blackTime - 1);
      if (b.blackTime === 0) {
        b.gameOver = true;
        b.status = `Pro wins on time!`;
      }
    }
    updated = true;
  });

  if (updated) io.emit('stateUpdate', getPublicState());
}, 1000);

io.on('connection', (socket) => {
  socket.emit('stateUpdate', getPublicState());

  socket.on('joinSimul', ({ name }) => {
    if (boards.length >= MAX_BOARDS) return;
    const boardId = boards.length;
    const cleanName = (name || '').trim().slice(0, 15) || `Player ${boardId + 1}`;
    boards.push(createBoard(boardId, cleanName, socket.id));
    socket.emit('joinedBoard', { boardId });
    io.emit('stateUpdate', getPublicState());
  });

  socket.on('startMatch', () => {
    matchStarted = true;
    boards.forEach(b => {
      if (!b.gameOver) b.status = 'In Progress';
    });
    io.emit('stateUpdate', getPublicState());
  });

  socket.on('makeMove', ({ boardId, from, to, role }) => {
    const b = boards[boardId];
    if (!b || b.gameOver || !matchStarted) return;

    const turn = b.chess.turn();
    if ((role === 'pro' && turn !== 'w') || (role === 'challenger' && turn !== 'b')) return;

    try {
      const move = b.chess.move({ from, to, promotion: 'q' });
      if (!move) return;

      b.lastMove = { from, to, by: role };
      b.drawOfferBy = null; // Clear pending draw offer once a move is played

      if (b.chess.isCheckmate()) {
        b.gameOver = true;
        b.status = turn === 'w' ? 'Pro wins by Checkmate!' : `${b.challengerName} wins by Checkmate!`;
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
    b.gameOver = true;
    b.drawOfferBy = null;
    b.status = role === 'pro' ? `${b.challengerName} wins (Pro resigned)` : `Pro wins (${b.challengerName} resigned)`;
    io.emit('stateUpdate', getPublicState());
  });

  socket.on('offerOrAcceptDraw', ({ boardId, role }) => {
    const b = boards[boardId];
    if (!b || b.gameOver || !matchStarted) return;

    if (!b.drawOfferBy) {
      b.drawOfferBy = role;
    } else if (b.drawOfferBy !== role) {
      b.gameOver = true;
      b.drawOfferBy = null;
      b.status = 'Draw by agreement!';
    }
    io.emit('stateUpdate', getPublicState());
  });

  socket.on('resetAll', () => {
    matchStarted = false;
    boards = [];
    io.emit('forceLobby');
    io.emit('stateUpdate', getPublicState());
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Simul Chess (Max ${MAX_BOARDS} Boards) running at http://localhost:${PORT}`));

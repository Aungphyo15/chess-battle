
require("dotenv").config();

const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const { Chess } = require("chess.js");
const crypto = require("crypto");
const { neon } = require("@neondatabase/serverless");

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const PORT = process.env.PORT || 3000;
const rooms = new Map();

const sql = process.env.DATABASE_URL
  ? neon(process.env.DATABASE_URL)
  : null;

// =====================================
// DATABASE
// =====================================

async function initDatabase() {
  if (!sql) {
    console.log("DATABASE_URL not set. Match history disabled.");
    return;
  }

  await sql`
    CREATE TABLE IF NOT EXISTS chess_matches (
      id BIGSERIAL PRIMARY KEY,
      room_code TEXT NOT NULL,
      result TEXT NOT NULL,
      move_history JSONB NOT NULL,
      played_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `;

  console.log("Neon database connected.");
}

async function saveFinishedMatch(room) {
  if (!sql || room.saved || !room.game.isGameOver()) return;

  room.saved = true;

  let result = "draw";

  if (room.game.isCheckmate()) {
    result = room.game.turn() === "w" ? "black_win" : "white_win";
  }

  try {
    await sql`
      INSERT INTO chess_matches (room_code, result, move_history)
      VALUES (
        ${room.code},
        ${result},
        ${JSON.stringify(room.game.history())}::jsonb
      )
    `;
    console.log("Saved match:", room.code, result);
  } catch (error) {
    room.saved = false;
    console.error("Database error:", error.message);
  }
}

// =====================================
// API
// =====================================

app.get("/api/health", (req, res) => {
  res.json({
    online: true,
    database: sql ? "configured" : "not configured",
    rooms: rooms.size
  });
});

app.get("/api/matches", async (req, res) => {
  if (!sql) {
    return res.status(503).json({
      success: false,
      message: "Database is not configured."
    });
  }

  try {
    const matches = await sql`
      SELECT id, room_code, result, move_history, played_at
      FROM chess_matches
      ORDER BY played_at DESC
      LIMIT 50
    `;

    res.json({ success: true, matches });
  } catch (error) {
    res.status(500).json({
      success: false,
      message: "Could not load match history."
    });
  }
});

// =====================================
// ROOM SYSTEM
// =====================================

function makeCode() {
  let code;

  do {
    code = crypto.randomBytes(4).toString("hex").slice(0, 6).toUpperCase();
  } while (rooms.has(code));

  return code;
}

function publicState(room) {
  return {
    code: room.code,
    fen: room.game.fen(),
    history: room.game.history(),
    players: {
      white: room.white ? "connected" : "waiting",
      black: room.black ? "connected" : "waiting"
    },
    turn: room.game.turn(),
    check: room.game.isCheck(),
    checkmate: room.game.isCheckmate(),
    stalemate: room.game.isStalemate(),
    draw: room.game.isDraw(),
    finished: room.game.isGameOver()
  };
}

function broadcast(room) {
  io.to(room.code).emit("gameState", publicState(room));
}

// =====================================
// MULTIPLAYER
// =====================================

io.on("connection", socket => {

  socket.on("createRoom", callback => {
    const code = makeCode();

    const room = {
      code,
      game: new Chess(),
      white: socket.id,
      black: null,
      saved: false
    };

    rooms.set(code, room);

    socket.join(code);
    socket.data.room = code;
    socket.data.color = "w";

    callback({
      success: true,
      code,
      color: "w",
      state: publicState(room)
    });

    broadcast(room);
  });

  socket.on("joinRoom", (code, callback) => {
    code = String(code || "").trim().toUpperCase();

    const room = rooms.get(code);

    if (!room) {
      return callback({
        success: false,
        message: "Room not found. Check the code."
      });
    }

    if (room.black) {
      return callback({
        success: false,
        message: "This room is already full."
      });
    }

    if (room.white === socket.id) {
      return callback({
        success: false,
        message: "You already created this room."
      });
    }

    room.black = socket.id;

    socket.join(code);
    socket.data.room = code;
    socket.data.color = "b";

    callback({
      success: true,
      code,
      color: "b",
      state: publicState(room)
    });

    broadcast(room);
  });

  socket.on("move", (data, callback) => {
    const room = rooms.get(socket.data.room);

    if (!room) {
      return callback({ success: false, message: "Room not found." });
    }

    if (room.game.isGameOver()) {
      return callback({ success: false, message: "Game has finished." });
    }

    const color = socket.data.color;

    if (
      !color ||
      room[color === "w" ? "white" : "black"] !== socket.id
    ) {
      return callback({
        success: false,
        message: "You are not a player in this room."
      });
    }

    if (room.game.turn() !== color) {
      return callback({ success: false, message: "It is not your turn." });
    }

    try {
      const move = room.game.move({
        from: data.from,
        to: data.to,
        promotion: data.promotion || "q"
      });

      if (!move) {
        return callback({ success: false, message: "Illegal move." });
      }

      callback({ success: true });
      broadcast(room);

      if (room.game.isGameOver()) {
        saveFinishedMatch(room);
      }
    } catch (error) {
      callback({ success: false, message: "Invalid move." });
    }
  });

  socket.on("restart", callback => {
    const room = rooms.get(socket.data.room);

    if (!room) {
      return callback({ success: false, message: "Room not found." });
    }

    room.game = new Chess();
    room.saved = false;

    broadcast(room);
    callback({ success: true });
  });

  socket.on("leaveRoom", callback => {
    const code = socket.data.room;
    const room = rooms.get(code);

    if (!room) {
      if (callback) callback({ success: true });
      return;
    }

    if (room.white === socket.id) room.white = null;
    if (room.black === socket.id) room.black = null;

    socket.leave(code);
    socket.data.room = null;
    socket.data.color = null;

    if (!room.white && !room.black) {
      rooms.delete(code);
    } else {
      broadcast(room);
      io.to(code).emit("notice", "A player left the room.");
    }

    if (callback) callback({ success: true });
  });

  socket.on("disconnect", () => {
    const code = socket.data.room;
    const room = rooms.get(code);

    if (!room) return;

    if (room.white === socket.id) room.white = null;
    if (room.black === socket.id) room.black = null;

    if (!room.white && !room.black) {
      rooms.delete(code);
    } else {
      broadcast(room);
      io.to(code).emit("notice", "A player disconnected.");
    }
  });
});

// =====================================
// CHESS WEBSITE
// =====================================

app.get("/", (req, res) => {
res.send(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Chess Battle</title>
<script src="/socket.io/socket.io.js"></script>

<style>
* { box-sizing:border-box; }

body {
  margin:0;
  background:#101827;
  color:#f8fafc;
  font-family:Arial,sans-serif;
}

header {
  text-align:center;
  padding:20px;
  background:linear-gradient(130deg,#172554,#4c1d95);
}

header h1 { margin:8px; }

main {
  max-width:1050px;
  margin:auto;
  padding:15px;
}

.panel {
  background:#1e293b;
  border:1px solid #334155;
  border-radius:15px;
  padding:17px;
  margin:13px 0;
}

h2 { color:#facc15; }

button,input,select {
  padding:12px;
  border:0;
  border-radius:9px;
  font-weight:bold;
  margin:4px;
}

button {
  background:#eab308;
  color:#111827;
  cursor:pointer;
}

button:hover { filter:brightness(1.15); }

button:disabled {
  opacity:.4;
  cursor:not-allowed;
}

input,select {
  background:#0f172a;
  color:white;
  border:1px solid #64748b;
}

#menu {
  text-align:center;
  padding:25px 12px;
}

.logo { font-size:60px; }

#game { display:none; }

.mode-buttons {
  display:flex;
  flex-wrap:wrap;
  justify-content:center;
  gap:8px;
}

.mode-buttons button {
  min-width:140px;
  font-size:15px;
}

.board-wrapper {
  width:100%;
  max-width:622px;
  margin:auto;
}

.board-container {
  display:grid;
  grid-template-columns:22px minmax(0,1fr);
  align-items:stretch;
}

#board {
  display:grid;
  grid-template-columns:repeat(8,minmax(0,1fr));
  width:100%;
  aspect-ratio:1;
  border:5px solid #854d0e;
  box-shadow:0 10px 30px #0007;
}

.board-ranks {
  display:grid;
  grid-template-rows:repeat(8,minmax(0,1fr));
  text-align:center;
  color:#facc15;
  font-size:13px;
  font-weight:bold;
}

.board-ranks span {
  display:flex;
  align-items:center;
  justify-content:center;
}

.board-files {
  display:grid;
  grid-template-columns:repeat(8,minmax(0,1fr));
  width:calc(100% - 22px);
  margin-left:22px;
  text-align:center;
  color:#facc15;
  font-weight:bold;
  padding-top:7px;
}

.square {
  aspect-ratio:1;
  display:flex;
  align-items:center;
  justify-content:center;
  position:relative;
  cursor:pointer;
  user-select:none;
  font-size:clamp(24px,6.5vw,58px);
}

.light { background:#f0d9b5; }
.dark { background:#b58863; }

.selected {
  box-shadow:inset 0 0 0 5px #facc15;
}

.target:after {
  content:"";
  position:absolute;
  width:25%;
  height:25%;
  border-radius:50%;
  background:#166534aa;
}

.capture:after {
  content:"";
  position:absolute;
  inset:4px;
  border:5px solid #16653499;
  border-radius:50%;
}

.white-piece {
  color:#fffdf4;
  text-shadow:1px 1px 1px #222,-1px -1px 1px #222,2px 3px 2px #333;
}

.black-piece {
  color:#171717;
  text-shadow:1px 1px 1px #fff7;
}

.layout {
  display:grid;
  grid-template-columns:minmax(0,1fr) 250px;
  gap:15px;
  align-items:start;
}

#status {
  font-size:19px;
  font-weight:bold;
  margin:12px 0;
}

#history {
  height:230px;
  overflow:auto;
  background:#0f172a;
  border-radius:9px;
  padding:10px;
  line-height:1.8;
  font-family:monospace;
}

#notice {
  color:#facc15;
  min-height:22px;
}

#roomCode {
  font-size:30px;
  letter-spacing:5px;
  color:#4ade80;
}

.small {
  color:#cbd5e1;
  font-size:13px;
  line-height:1.6;
}

#guideBox {
  background:#0f172a;
  padding:14px;
  border-radius:10px;
  line-height:1.7;
  margin-top:12px;
}

.hidden { display:none!important; }

@media(max-width:700px) {
  .layout { grid-template-columns:1fr; }
  #history { height:130px; }
  main { padding:8px; }
  header h1 { font-size:24px; }
}
</style>
</head>

<body>

<header>
  <div style="font-size:42px">♔ ♕ ♖ ♗ ♘ ♙</div>
  <h1>♟️ CHESS BATTLE</h1>
  <p>Online · Bot · Couch · Guide</p>
</header>

<main>

<div class="panel" id="menu">

  <div class="logo">♔ ♕ ♖ ♗ ♘ ♙</div>
  <h1>CHOOSE YOUR GAME MODE</h1>

  <div class="mode-buttons">
    <button onclick="showOnline()">🌐 ONLINE</button>
    <button onclick="startBot()">🤖 BOT MODE</button>
    <button onclick="startCouch()">👥 COUCH MODE</button>
    <button onclick="startGuide()">📘 GUIDE MODE</button>
  </div>

  <div id="onlineOptions" class="hidden">
    <h2>🌐 ONLINE MULTIPLAYER</h2>

    <button onclick="createRoom()">➕ CREATE ROOM</button>

    <div style="margin:15px">
      <input id="joinCode"
        placeholder="ENTER ROOM CODE"
        maxlength="6"
        style="text-transform:uppercase;width:190px">

      <button onclick="joinRoom()">🔑 JOIN ROOM</button>
    </div>
  </div>

  <div id="botOptions" class="hidden">
    <h2>🤖 PLAY AGAINST BOT</h2>
    <p>Choose your difficulty:</p>

    <select id="difficulty">
      <option value="easy">Easy</option>
      <option value="medium" selected>Medium</option>
      <option value="hard">Hard</option>
    </select>

    <p>Choose your colour:</p>

    <select id="botColor">
      <option value="w">⚪ White</option>
      <option value="b">⚫ Black</option>
    </select>

    <br>
    <button onclick="beginBot()">START BOT GAME</button>
  </div>

  <p id="menuMessage"></p>
</div>

<div id="game">

  <div class="panel" id="onlineInfo">
    <h2>🌐 ONLINE ROOM</h2>
    <div>Room code:</div>
    <div id="roomCode">------</div>
    <button onclick="copyCode()">📋 COPY CODE</button>
    <p id="connection">Connecting...</p>
    <p id="players">Waiting for players...</p>
  </div>

  <div class="panel">
    <h2 id="modeTitle">CHESS GAME</h2>
    <div id="status">White to move</div>
    <div id="notice"></div>

    <div class="layout">
      <div>

        <div class="board-wrapper">
          <div class="board-container">
            <div class="board-ranks" id="boardRanks"></div>
            <div id="board"></div>
          </div>
          <div class="board-files" id="boardFiles"></div>
        </div>

        <div style="text-align:center;margin-top:12px">
          <button onclick="restart()">🔄 Restart</button>
          <button onclick="flipBoard()">🔃 Flip Board</button>
        </div>

      </div>

      <div>
        <h2>📜 Move History</h2>
        <div id="history">No moves yet.</div>
        <p class="small">
          Tap your piece, then tap a highlighted square.
          <br>🟢 Dots = legal moves.
          <br>🟢 Rings = captures.
        </p>
      </div>
    </div>

    <div id="guideBox" class="hidden">
      <h2>📘 CHESS GUIDE</h2>
      <p id="guideText">
        Select a piece to learn how it moves.
      </p>

      <div class="mode-buttons">
        <button onclick="explainPiece('p')">♟ Pawn</button>
        <button onclick="explainPiece('r')">♜ Rook</button>
        <button onclick="explainPiece('n')">♞ Knight</button>
        <button onclick="explainPiece('b')">♝ Bishop</button>
        <button onclick="explainPiece('q')">♛ Queen</button>
        <button onclick="explainPiece('k')">♚ King</button>
      </div>

      <p class="small">
        Coordinates: letters a–h go across the bottom.
        Numbers 1–8 go up the left side.
        For example, e4 means file e and rank 4.
      </p>
    </div>
  </div>

  <div class="panel">
    <h2>👑 Players</h2>
    <p id="yourColor">Your colour: --</p>
    <p id="turnInfo">Waiting...</p>
    <button onclick="backToMenu()">🏠 Back to Menu</button>
  </div>

</div>

</main>

<script type="module">

import { Chess } from
"https://cdn.jsdelivr.net/npm/chess.js@1.4.0/+esm";

const socket = io();

let game = new Chess();

let roomCode = "";
let myColor = "";
let mode = "";
let selected = null;
let legalMoves = [];
let flipped = false;
let gameStarted = false;
let busy = false;
let difficulty = "medium";
let botColor = "b";

const glyph = {
  wk:"♔",wq:"♕",wr:"♖",wb:"♗",wn:"♘",wp:"♙",
  bk:"♚",bq:"♛",br:"♜",bb:"♝",bn:"♞",bp:"♟"
};

const pieceInfo = {
  p:"Pawn: moves forward one square. On its first move, it can move two squares. It captures diagonally.",
  r:"Rook: moves horizontally or vertically any number of empty squares.",
  n:"Knight: moves in an L shape: two squares in one direction and one sideways. It can jump over pieces.",
  b:"Bishop: moves diagonally any number of empty squares.",
  q:"Queen: moves horizontally, vertically, or diagonally any number of empty squares.",
  k:"King: moves one square in any direction. Protect your king!"
};

function message(text) {
  document.getElementById("notice").textContent = text;
}

function menuMessage(text) {
  document.getElementById("menuMessage").textContent = text;
}

function showMenu() {
  document.getElementById("menu").style.display = "block";
  document.getElementById("game").style.display = "none";
}

function showOnline() {
  document.getElementById("onlineOptions").classList.remove("hidden");
  document.getElementById("botOptions").classList.add("hidden");
}

function showBotOptions() {
  document.getElementById("botOptions").classList.remove("hidden");
  document.getElementById("onlineOptions").classList.add("hidden");
}

function showGame(title) {
  document.getElementById("menu").style.display = "none";
  document.getElementById("game").style.display = "block";
  document.getElementById("modeTitle").textContent = title;
  document.getElementById("onlineInfo").classList.toggle(
    "hidden", mode !== "online"
  );
  document.getElementById("guideBox").classList.toggle(
    "hidden", mode !== "guide"
  );
}

// =====================================
// START ONLINE
// =====================================

function startOnline(data) {
  mode = "online";
  roomCode = data.code;
  myColor = data.color;
  gameStarted = true;
  selected = null;
  legalMoves = [];
  flipped = myColor === "b";

  showGame("🌐 ONLINE MULTIPLAYER");

  document.getElementById("roomCode").textContent = roomCode;
  document.getElementById("yourColor").textContent =
    "Your colour: " + (myColor === "w" ? "⚪ White" : "⚫ Black");

  updateOnlineState(data.state);
}

function createRoom() {
  menuMessage("Creating room...");

  socket.emit("createRoom", result => {
    if (!result.success) return menuMessage(result.message);
    startOnline(result);
  });
}

function joinRoom() {
  const code = document.getElementById("joinCode")
    .value.trim().toUpperCase();

  if (code.length !== 6) {
    return menuMessage("Enter a 6-character room code.");
  }

  menuMessage("Joining room...");

  socket.emit("joinRoom", code, result => {
    if (!result.success) return menuMessage(result.message);
    startOnline(result);
  });
}

// =====================================
// BOT MODE
// =====================================

function startBot() {
  showBotOptions();
}

function beginBot() {
  mode = "bot";
  difficulty = document.getElementById("difficulty").value;
  botColor = document.getElementById("botColor").value;

  game = new Chess();
  gameStarted = true;
  myColor = botColor === "w" ? "b" : "w";
  flipped = myColor === "b";

  selected = null;
  legalMoves = [];
  busy = false;

  showGame("🤖 BOT MODE");

  document.getElementById("yourColor").textContent =
    "You: " + (myColor === "w" ? "⚪ White" : "⚫ Black");

  document.getElementById("players").textContent =
    "You vs Chess Bot";

  updateLocalGame();

  if (game.turn() === botColor) {
    setTimeout(botMove, 500);
  }
}

function evaluateBoard(chess) {
  const values = { p:100, n:320, b:330, r:500, q:900, k:20000 };
  let score = 0;

  for (const row of chess.board()) {
    for (const piece of row) {
      if (!piece) continue;
      score += (piece.color === botColor ? 1 : -1) * values[piece.type];
    }
  }

  return score;
}

function chooseBotMove() {
  const moves = game.moves({ verbose:true });

  if (!moves.length) return null;

  if (difficulty === "easy") {
    return moves[Math.floor(Math.random() * moves.length)];
  }

  const scored = moves.map(move => {
    game.move(move);

    let score = evaluateBoard(game);

    if (game.isCheckmate()) {
      score += 100000;
    } else if (game.isCheck()) {
      score += botColor === game.turn() ? -25 : 25;
    }

    if (difficulty === "hard" && !game.isGameOver()) {
      const replies = game.moves({ verbose:true });
      let worstReply = 0;

      for (const reply of replies) {
        game.move(reply);
        const replyScore = evaluateBoard(game);
        game.undo();

        worstReply = Math.min(worstReply, replyScore);
      }

      score = (score + worstReply) / 2;
    }

    game.undo();

    score += Math.random() * (difficulty === "hard" ? 1 : 35);

    return { move, score };
  });

  scored.sort((a,b) =>
    botColor === "w"
      ? b.score - a.score
      : a.score - b.score
  );

  return scored[0].move;
}

function botMove() {
  if (
    mode !== "bot" ||
    !gameStarted ||
    game.isGameOver() ||
    game.turn() !== botColor
  ) return;

  const move = chooseBotMove();

  if (!move) return;

  game.move({
    from:move.from,
    to:move.to,
    promotion:"q"
  });

  selected = null;
  legalMoves = [];

  updateLocalGame();

  if (game.isGameOver()) {
    message("Game over!");
  }
}

// =====================================
// COUCH MODE
// =====================================

function startCouch() {
  mode = "couch";
  game = new Chess();
  gameStarted = true;
  myColor = null;
  flipped = false;

  selected = null;
  legalMoves = [];
  busy = false;

  showGame("👥 COUCH MODE");

  document.getElementById("yourColor").textContent =
    "Two players · Same device";

  document.getElementById("players").textContent =
    "⚪ White vs ⚫ Black";

  updateLocalGame();
}

// =====================================
// GUIDE MODE
// =====================================

function startGuide() {
  mode = "guide";
  game = new Chess();
  gameStarted = true;
  myColor = null;
  flipped = false;

  selected = null;
  legalMoves = [];

  showGame("📘 CHESS GUIDE");

  document.getElementById("yourColor").textContent =
    "Learning mode · Free practice";

  document.getElementById("guideText").textContent =
    "Choose a piece above to learn how it moves. Select pieces on the board to see their legal moves.";

  updateLocalGame();
}

function explainPiece(type) {
  document.getElementById("guideText").textContent = pieceInfo[type];
}

// =====================================
// LEAVE / MENU
// =====================================

function backToMenu() {
  if (mode === "online") {
    socket.emit("leaveRoom");
  }

  mode = "";
  gameStarted = false;
  roomCode = "";
  selected = null;
  legalMoves = [];

  showMenu();
}

// =====================================
// COPY ROOM
// =====================================

function copyCode() {
  if (!roomCode) return;

  if (!navigator.clipboard) {
    return message("Room code: " + roomCode);
  }

  navigator.clipboard.writeText(roomCode)
    .then(() => message("Room code copied!"))
    .catch(() => message("Room code: " + roomCode));
}

// =====================================
// FLIP BOARD
// =====================================

function flipBoard() {
  flipped = !flipped;
  render();
}

// =====================================
// ONLINE STATE
// =====================================

function updateOnlineState(state) {
  if (mode !== "online" || !state) return;

  game.load(state.fen);
  selected = null;
  legalMoves = [];
  busy = false;

  document.getElementById("players").textContent =
    "⚪ White: " + state.players.white +
    " | ⚫ Black: " + state.players.black;

  document.getElementById("connection").textContent =
    "🌐 Connected to room " + roomCode;

  updateStatus(state);
  updateHistory(state.history);
  render();
}

function updateStatus(state) {
  let status = "";

  if (state.checkmate) {
    status = "🏆 CHECKMATE! " +
      (state.turn === "w" ? "Black" : "White") + " wins!";
  } else if (state.stalemate) {
    status = "🤝 DRAW! Stalemate.";
  } else if (state.draw) {
    status = "🤝 DRAW!";
  } else {
    status =
      (state.turn === "w" ? "⚪ White" : "⚫ Black") +
      " to move" + (state.check ? " · CHECK!" : "");
  }

  document.getElementById("status").textContent = status;

  document.getElementById("turnInfo").textContent =
    state.finished
      ? "Game finished."
      : state.turn === myColor
        ? "🟢 Your turn!"
        : "⏳ Waiting for opponent...";
}

// =====================================
// LOCAL GAME STATUS
// =====================================

function updateLocalGame() {
  const finished = game.isGameOver();
  const turn = game.turn();

  let status;

  if (game.isCheckmate()) {
    status = "🏆 CHECKMATE! " +
      (turn === "w" ? "Black" : "White") + " wins!";
  } else if (game.isStalemate()) {
    status = "🤝 STALEMATE! Draw.";
  } else if (game.isDraw()) {
    status = "🤝 DRAW!";
  } else {
    status = (turn === "w" ? "⚪ White" : "⚫ Black") +
      " to move" + (game.isCheck() ? " · CHECK!" : "");
  }

  document.getElementById("status").textContent = status;

  if (mode === "bot") {
    document.getElementById("turnInfo").textContent =
      finished ? "Game finished." :
      turn === myColor ? "🟢 Your turn!" : "🤖 Bot is thinking...";
  } else if (mode === "couch") {
    document.getElementById("turnInfo").textContent =
      finished ? "Game finished." :
      turn === "w" ? "⚪ White's turn" : "⚫ Black's turn";
  } else {
    document.getElementById("turnInfo").textContent =
      finished ? "Game finished." : "Practice your moves!";
  }

  updateHistory(game.history());
  render();
}

// =====================================
// SOCKET EVENTS
// =====================================

socket.on("gameState", state => {
  if (mode === "online") updateOnlineState(state);
});

socket.on("notice", message);

socket.on("connect", () => {
  const el = document.getElementById("connection");
  if (el) el.textContent = "🟢 Server connected";
});

socket.on("disconnect", () => {
  const el = document.getElementById("connection");
  if (el) el.textContent = "🔴 Server disconnected";

  if (mode === "online") message("Connection lost. Reconnecting...");
});

// =====================================
// MOVE HISTORY
// =====================================

function updateHistory(history) {
  const el = document.getElementById("history");

  if (!history || !history.length) {
    el.textContent = "No moves yet.";
    return;
  }

  el.innerHTML = "";

  for (let i = 0; i < history.length; i += 2) {
    const row = document.createElement("div");

    row.style.display = "grid";
    row.style.gridTemplateColumns = "35px 1fr 1fr";

    const number = document.createElement("span");
    number.textContent = (Math.floor(i / 2) + 1) + ".";

    const white = document.createElement("span");
    const black = document.createElement("span");

    white.textContent = history[i] || "";
    black.textContent = history[i + 1] || "";

    row.append(number, white, black);
    el.appendChild(row);
  }

  el.scrollTop = el.scrollHeight;
}

// =====================================
// DRAW BOARD + COORDINATES
// =====================================

function render() {
  if (!gameStarted) return;

  const el = document.getElementById("board");
  const ranks = document.getElementById("boardRanks");
  const files = document.getElementById("boardFiles");

  el.innerHTML = "";
  ranks.innerHTML = "";
  files.innerHTML = "";

  const board = game.board();

  // Numbers on the LEFT
  for (let i = 0; i < 8; i++) {
    const span = document.createElement("span");

    span.textContent = flipped ? i + 1 : 8 - i;
    ranks.appendChild(span);
  }

  // Letters BELOW
  for (let i = 0; i < 8; i++) {
    const span = document.createElement("span");

    span.textContent = "abcdefgh"[flipped ? 7 - i : i];
    files.appendChild(span);
  }

  // Chess squares
  for (let j = 0; j < 64; j++) {
    const row = flipped
      ? 7 - Math.floor(j / 8)
      : Math.floor(j / 8);

    const col = flipped
      ? 7 - (j % 8)
      : j % 8;

    const square = "abcdefgh"[col] + (8 - row);
    const piece = board[row][col];

    const div = document.createElement("div");

    div.className =
      "square " + ((row + col) % 2 ? "dark" : "light");

    if (selected === square) {
      div.classList.add("selected");
    }

    const target = legalMoves.find(m => m.to === square);

    if (target) {
      div.classList.add(
        target.captured ? "capture" : "target"
      );
    }

    if (piece) {
      const span = document.createElement("span");

      span.className =
        piece.color === "w" ? "white-piece" : "black-piece";

      span.textContent = glyph[piece.color + piece.type];

      div.appendChild(span);
    }

    div.addEventListener("click", () => clickSquare(square));

    el.appendChild(div);
  }
}

// =====================================
// CLICK SQUARE
// =====================================

function clickSquare(square) {
  if (!gameStarted || busy || game.isGameOver()) return;

  if (mode === "online" && game.turn() !== myColor) return;
  if (mode === "bot" && game.turn() === botColor) return;

  const piece = game.get(square);

  if (selected) {
    const move = legalMoves.find(m => m.to === square);

    if (move) {
      let promotion = "q";

      if (move.flags.includes("p")) {
        const choice = prompt(
          "Promote to: Q = Queen, R = Rook, B = Bishop, N = Knight",
          "q"
        );

        promotion = (choice || "q").toLowerCase();

        if (!["q","r","b","n"].includes(promotion)) {
          promotion = "q";
        }
      }

      makeMove(selected, square, promotion);
      return;
    }
  }

  if (piece && (
    mode !== "online" ||
    piece.color === myColor
  )) {
    selected = square;
    legalMoves = game.moves({
      square,
      verbose:true
    });
  } else {
    selected = null;
    legalMoves = [];
  }

  if (mode === "guide") {
    const selectedPiece = piece ? pieceInfo[piece.type] : null;

    if (selectedPiece) {
      document.getElementById("guideText").textContent =
        selectedPiece;
    }
  }

  render();
}

// =====================================
// MAKE MOVE
// =====================================

function makeMove(from, to, promotion = "q") {
  if (busy) return;

  if (mode === "online") {
    busy = true;

    socket.emit("move", { from, to, promotion }, result => {
      busy = false;

      if (!result.success) {
        message(result.message);
      }
    });

    selected = null;
    legalMoves = [];
    render();
    return;
  }

  try {
    game.move({ from, to, promotion });
  } catch (error) {
    message("That move is not allowed.");
    return;
  }

  selected = null;
  legalMoves = [];

  updateLocalGame();

  if (mode === "bot" && !game.isGameOver()) {
    if (game.turn() === botColor) {
      setTimeout(botMove, 450);
    }
  }
}

// =====================================
// RESTART
// =====================================

function restart() {
  if (mode === "online") {
    if (!confirm("Restart the game for both players?")) return;

    socket.emit("restart", result => {
      if (!result.success) message(result.message);
      else message("New game started!");
    });

    return;
  }

  if (!confirm("Start a new game?")) return;

  game = new Chess();
  selected = null;
  legalMoves = [];
  busy = false;

  updateLocalGame();

  if (mode === "bot" && game.turn() === botColor) {
    setTimeout(botMove, 500);
  }

  message("New game started!");
}

// =====================================
// HTML BUTTON FUNCTIONS
// =====================================

window.showOnline = showOnline;
window.startBot = startBot;
window.startCouch = startCouch;
window.startGuide = startGuide;
window.beginBot = beginBot;
window.createRoom = createRoom;
window.joinRoom = joinRoom;
window.copyCode = copyCode;
window.flipBoard = flipBoard;
window.restart = restart;
window.backToMenu = backToMenu;
window.explainPiece = explainPiece;

</script>
</body>
</html>`);
});

// =====================================
// START SERVER
// =====================================

async function startServer() {
  try {
    await initDatabase();

    server.listen(PORT, () => {
      console.log("================================");
      console.log("♟️ CHESS BATTLE");
      console.log("Server running on port " + PORT);
      console.log("Open http://localhost:" + PORT);
      console.log("================================");
    });
  } catch (error) {
    console.error("Server startup failed:", error);
    process.exit(1);
  }
}

startServer();

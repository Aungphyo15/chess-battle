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

// ===============================
// NEON DATABASE
// ===============================

async function initDatabase() {
  if (!sql) {
    console.log("DATABASE_URL not set — match history will not be saved.");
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

  console.log("Neon database connected; match history table ready.");
}

async function saveFinishedMatch(room) {
  if (!sql || room.saved || !room.game.isGameOver()) return;

  room.saved = true;

  let result = "draw";

  if (room.game.isCheckmate()) {
    result = room.game.turn() === "w"
      ? "black_win"
      : "white_win";
  }

  try {
    await sql`
      INSERT INTO chess_matches
        (room_code, result, move_history)
      VALUES (
        ${room.code},
        ${result},
        ${JSON.stringify(room.game.history())}::jsonb
      )
    `;

    console.log("Saved finished match:", room.code, result);

  } catch (error) {
    room.saved = false;
    console.error("Could not save match:", error.message);
  }
}

// ===============================
// API ROUTES
// ===============================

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

    res.json({
      success: true,
      matches
    });

  } catch (error) {
    console.error(error);

    res.status(500).json({
      success: false,
      message: "Could not load match history."
    });
  }
});

// ===============================
// ROOM SYSTEM
// ===============================

function makeCode() {
  let code;

  do {
    code = crypto.randomBytes(4)
      .toString("hex")
      .slice(0, 6)
      .toUpperCase();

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

// ===============================
// MULTIPLAYER SOCKETS
// ===============================

io.on("connection", socket => {

  // CREATE ROOM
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

  // JOIN ROOM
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

  // MAKE MOVE
  socket.on("move", (data, callback) => {
    const room = rooms.get(socket.data.room);

    if (!room) {
      return callback({
        success: false,
        message: "Room no longer exists."
      });
    }

    if (room.game.isGameOver()) {
      return callback({
        success: false,
        message: "The game has finished."
      });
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
      return callback({
        success: false,
        message: "It is not your turn."
      });
    }

    try {
      const move = room.game.move({
        from: data.from,
        to: data.to,
        promotion: data.promotion || "q"
      });

      if (!move) {
        return callback({
          success: false,
          message: "Illegal move."
        });
      }

      callback({ success: true });

      broadcast(room);

      // Save completed matches
      if (room.game.isGameOver()) {
        saveFinishedMatch(room);
      }

    } catch (error) {
      callback({
        success: false,
        message: "Invalid move."
      });
    }
  });

  // RESTART
  socket.on("restart", callback => {
    const room = rooms.get(socket.data.room);

    if (!room) {
      return callback({
        success: false,
        message: "Room not found."
      });
    }

    room.game = new Chess();
    room.saved = false;

    broadcast(room);

    callback({ success: true });
  });

  // LEAVE ROOM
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

  // DISCONNECT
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

// ===============================
// COMPLETE HTML WEBSITE
// ===============================

app.get("/", (req, res) => {
res.send(`<!DOCTYPE html>
<html lang="en">

<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">

<title>Chess Battle Online</title>

<script src="/socket.io/socket.io.js"></script>

<style>

* {
  box-sizing: border-box;
}

body {
  margin: 0;
  background: #101827;
  color: #f8fafc;
  font-family: Arial, sans-serif;
}

header {
  text-align: center;
  padding: 20px;
  background: linear-gradient(130deg,#172554,#4c1d95);
}

header h1 {
  margin: 8px;
  font-size: 32px;
}

header p {
  color: #dbeafe;
}

main {
  max-width: 1000px;
  margin: auto;
  padding: 15px;
}

.panel {
  background: #1e293b;
  border: 1px solid #334155;
  border-radius: 15px;
  padding: 17px;
  margin: 13px 0;
}

h2 {
  color: #facc15;
  margin-top: 0;
}

button,
input {
  padding: 12px;
  border: 0;
  border-radius: 9px;
  font-weight: bold;
  margin: 4px;
}

button {
  background: #eab308;
  color: #111827;
  cursor: pointer;
}

button:hover {
  filter: brightness(1.15);
}

button:disabled {
  opacity: .4;
  cursor: not-allowed;
}

input {
  background: #0f172a;
  color: white;
  border: 1px solid #64748b;
}

#menu {
  text-align: center;
  padding: 30px 12px;
}

#menu .logo {
  font-size: 65px;
}

#menu button {
  font-size: 17px;
}

#game {
  display: none;
}

#board {
  display: grid;
  grid-template-columns: repeat(8,1fr);
  width: 100%;
  max-width: 600px;
  margin: auto;
  border: 6px solid #854d0e;
  box-shadow: 0 10px 30px #0007;
}

.board-wrapper {
  width: 100%;
  max-width: 600px;
  margin: auto;
}

.board-files {
  display: grid;
  grid-template-columns: repeat(8,1fr);
  text-align: center;
  color: #facc15;
  font-weight: bold;
  padding-top: 7px;
}

.board-ranks {
  position: absolute;
  left: 0;
  top: 0;
  height: 100%;
  display: grid;
  grid-template-rows: repeat(8,1fr);
  pointer-events: none;
}

.board-ranks span {
  display: flex;
  align-items: center;
  justify-content: center;
  width: 20px;
  font-size: 12px;
  font-weight: bold;
  color: #facc15;
}

.board-container {
  position: relative;
  padding-left: 22px;
}

.square {
  aspect-ratio: 1;
  display: flex;
  align-items: center;
  justify-content: center;
  position: relative;
  cursor: pointer;
  user-select: none;
  font-size: clamp(25px,6.5vw,58px);
}

.light {
  background: #f0d9b5;
}

.dark {
  background: #b58863;
}

.selected {
  box-shadow: inset 0 0 0 5px #facc15;
}

.target:after {
  content: "";
  position: absolute;
  width: 25%;
  height: 25%;
  border-radius: 50%;
  background: #166534aa;
}

.capture:after {
  content: "";
  position: absolute;
  inset: 4px;
  border: 5px solid #16653499;
  border-radius: 50%;
}

.white-piece {
  color: #fffdf4;
  text-shadow:
    1px 1px 1px #222,
    -1px -1px 1px #222,
    2px 3px 2px #333;
}

.black-piece {
  color: #171717;
  text-shadow: 1px 1px 1px #fff7;
}

.layout {
  display: grid;
  grid-template-columns: minmax(0,1fr) 250px;
  gap: 15px;
  align-items: start;
}

#status {
  font-size: 19px;
  font-weight: bold;
  margin: 12px 0;
}

#history {
  height: 230px;
  overflow: auto;
  background: #0f172a;
  border-radius: 9px;
  padding: 10px;
  line-height: 1.8;
  font-family: monospace;
}

#notice {
  color: #facc15;
  min-height: 22px;
}

#roomCode {
  font-size: 30px;
  letter-spacing: 5px;
  color: #4ade80;
}

.small {
  color: #cbd5e1;
  font-size: 13px;
}

@media(max-width:700px) {
  .layout {
    grid-template-columns: 1fr;
  }

  #history {
    height: 130px;
  }

  header h1 {
    font-size: 25px;
  }

  main {
    padding: 8px;
  }
}

</style>
</head>

<body>

<header>

  <div style="font-size:43px">
    ♔ ♕ ♖ ♗ ♘ ♙
  </div>

  <h1>♟️ CHESS BATTLE ONLINE</h1>

  <p>Play chess with your friends anywhere! 🌐</p>

</header>

<main>

<div class="panel" id="menu">

  <div class="logo">♔ ♕ ♖ ♗ ♘ ♙</div>

  <h1>READY TO PLAY?</h1>

  <p>Create an online room or join your friend's room.</p>

  <h2>🌐 ONLINE MULTIPLAYER</h2>

  <button onclick="createRoom()">
    ➕ CREATE ROOM
  </button>

  <div style="margin:20px">

    <input
      id="joinCode"
      placeholder="ENTER ROOM CODE"
      maxlength="6"
      style="text-transform:uppercase;width:190px"
    >

    <button onclick="joinRoom()">
      🔑 JOIN ROOM
    </button>

  </div>

  <p id="menuMessage"></p>

  <p class="small">
    One room supports two players.
  </p>

</div>

<div id="game">

  <div class="panel">

    <h2>🌐 ONLINE ROOM</h2>

    <div>Room code:</div>

    <div id="roomCode">------</div>

    <button onclick="copyCode()">
      📋 COPY CODE
    </button>

    <p id="connection">Connecting...</p>

    <p id="players">Waiting for players...</p>

  </div>

  <div class="panel">

    <div id="status">Waiting for opponent...</div>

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

          <button onclick="restart()">
            🔄 Restart Game
          </button>

          <button onclick="flipBoard()">
            🔃 Flip Board
          </button>

        </div>

      </div>

      <div>

        <h2>📜 Move History</h2>

        <div id="history">
          No moves yet.
        </div>

        <p class="small">
          Tap your piece, then tap a highlighted square.
        </p>

        <p class="small">
          🟢 Dots = legal moves.
        </p>

        <p class="small">
          🟢 Rings = captures.
        </p>

      </div>

    </div>

  </div>

  <div class="panel">

    <h2>👑 Your Player</h2>

    <p id="yourColor">Your colour: --</p>

    <p id="turnInfo">Waiting...</p>

    <button onclick="leaveRoom()">
      🏠 Leave Room
    </button>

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
let selected = null;
let legalMoves = [];
let flipped = false;
let gameStarted = false;
let busy = false;

const glyph = {
  wk:"♔",wq:"♕",wr:"♖",wb:"♗",wn:"♘",wp:"♙",
  bk:"♚",bq:"♛",br:"♜",bb:"♝",bn:"♞",bp:"♟"
};

function message(text) {
  document.getElementById("notice").textContent = text;
}

function showMenuMessage(text) {
  document.getElementById("menuMessage").textContent = text;
}

// ===============================
// START ONLINE GAME
// ===============================

function startOnline(data) {

  roomCode = data.code;
  myColor = data.color;

  gameStarted = true;

  selected = null;
  legalMoves = [];

  document.getElementById("menu").style.display = "none";
  document.getElementById("game").style.display = "block";

  document.getElementById("roomCode").textContent = roomCode;

  document.getElementById("yourColor").textContent =
    "Your colour: " +
    (myColor === "w" ? "⚪ White" : "⚫ Black");

  flipped = myColor === "b";

  updateState(data.state);
}

// ===============================
// CREATE ROOM
// ===============================

function createRoom() {

  showMenuMessage("Creating room...");

  socket.emit("createRoom", result => {

    if (!result.success) {
      return showMenuMessage(result.message);
    }

    startOnline(result);

  });
}

// ===============================
// JOIN ROOM
// ===============================

function joinRoom() {

  const code = document
    .getElementById("joinCode")
    .value
    .trim()
    .toUpperCase();

  if (code.length !== 6) {
    return showMenuMessage(
      "Enter a 6-character room code."
    );
  }

  showMenuMessage("Joining room...");

  socket.emit("joinRoom", code, result => {

    if (!result.success) {
      return showMenuMessage(result.message);
    }

    startOnline(result);

  });
}

// ===============================
// LEAVE ROOM
// ===============================

function leaveRoom() {

  socket.emit("leaveRoom", () => {

    gameStarted = false;

    roomCode = "";
    myColor = "";

    selected = null;
    legalMoves = [];

    document.getElementById("game").style.display = "none";
    document.getElementById("menu").style.display = "block";

    showMenuMessage("You left the room.");

  });

}

// ===============================
// COPY ROOM CODE
// ===============================

function copyCode() {

  if (!roomCode) return;

  if (!navigator.clipboard) {
    return message("Room code: " + roomCode);
  }

  navigator.clipboard.writeText(roomCode)
    .then(() => message("Room code copied!"))
    .catch(() => message("Your room code is " + roomCode));

}

// ===============================
// FLIP BOARD
// ===============================

function flipBoard() {

  flipped = !flipped;

  render();

}

// ===============================
// UPDATE GAME STATE
// ===============================

function updateState(state) {

  if (!gameStarted || !state) return;

  game.load(state.fen);

  selected = null;
  legalMoves = [];
  busy = false;

  document.getElementById("players").textContent =
    "⚪ White: " + state.players.white +
    "  |  ⚫ Black: " + state.players.black;

  document.getElementById("connection").textContent =
    "🌐 Connected to room " + roomCode;

  if (state.checkmate) {

    document.getElementById("status").textContent =
      "🏆 CHECKMATE! " +
      (state.turn === "w" ? "Black" : "White") +
      " wins!";

  } else if (state.stalemate) {

    document.getElementById("status").textContent =
      "🤝 DRAW! Stalemate.";

  } else if (state.draw) {

    document.getElementById("status").textContent =
      "🤝 DRAW!";

  } else {

    document.getElementById("status").textContent =
      (state.turn === "w" ? "⚪ White" : "⚫ Black") +
      " to move" +
      (state.check ? " · 🚨 CHECK!" : "");

  }

  document.getElementById("turnInfo").textContent =
    state.finished
      ? "Game finished."
      : state.turn === myColor
        ? "🟢 It is YOUR turn!"
        : "⏳ Waiting for opponent...";

  updateHistory(state.history);

  render();

}

// ===============================
// SOCKET EVENTS
// ===============================

socket.on("gameState", updateState);

socket.on("notice", message);

socket.on("connect", () => {

  document.getElementById("connection").textContent =
    "🟢 Server connected";

});

socket.on("disconnect", () => {

  document.getElementById("connection").textContent =
    "🔴 Server disconnected";

  message("Connection lost. Reconnecting...");

});

// ===============================
// MOVE HISTORY
// ===============================

function updateHistory(history) {

  const el = document.getElementById("history");

  if (!history.length) {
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

// ===============================
// DRAW CHESS BOARD
// ===============================

// ===============================
// DRAW CHESS BOARD WITH COORDINATES
// ===============================

function render() {

  if (!gameStarted) return;

  const el = document.getElementById("board");
  const ranks = document.getElementById("boardRanks");
  const files = document.getElementById("boardFiles");

  el.innerHTML = "";
  ranks.innerHTML = "";
  files.innerHTML = "";

  const board = game.board();

  // ROW LABELS: 1–8
  for (let i = 0; i < 8; i++) {

    const span = document.createElement("span");

    span.textContent = flipped
      ? i + 1
      : 8 - i;

    ranks.appendChild(span);

  }

  // COLUMN LABELS: a–h
  for (let i = 0; i < 8; i++) {

    const span = document.createElement("span");

    span.textContent = "abcdefgh"[
      flipped ? 7 - i : i
    ];

    files.appendChild(span);

  }

  // CHESS SQUARES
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
        piece.color === "w"
          ? "white-piece"
          : "black-piece";

      span.textContent =
        glyph[piece.color + piece.type];

      div.appendChild(span);

    }

    div.addEventListener("click", () => {
      clickSquare(square);
    });

    el.appendChild(div);

  }

}

// ===============================
// CLICK CHESS SQUARE
// ===============================

function clickSquare(square) {

  if (!gameStarted || busy || game.isGameOver()) return;

  if (game.turn() !== myColor) return;

  const piece = game.get(square);

  if (selected) {

    const move = legalMoves.find(m => m.to === square);

    if (move) {

      if (move.flags.includes("p")) {

        const choice = prompt(
          "Promote to: Q = Queen, R = Rook, B = Bishop, N = Knight",
          "q"
        );

        const p = (choice || "q").toLowerCase();

        sendMove(
          selected,
          square,
          ["q", "r", "b", "n"].includes(p) ? p : "q"
        );

      } else {

        sendMove(selected, square);

      }

      return;

    }

  }

  if (piece && piece.color === myColor) {

    selected = square;

    legalMoves = game.moves({
      square,
      verbose: true
    });

  } else {

    selected = null;
    legalMoves = [];

  }

  render();

}

// ===============================
// SEND MOVE TO SERVER
// ===============================

function sendMove(from, to, promotion = "q") {

  if (busy) return;

  busy = true;

  socket.emit("move", {
    from,
    to,
    promotion
  }, result => {

    busy = false;

    if (!result.success) {
      message(result.message);
    }

  });

  selected = null;
  legalMoves = [];

  render();

}

// ===============================
// RESTART GAME
// ===============================

function restart() {

  if (!confirm("Restart the game for both players?")) {
    return;
  }

  socket.emit("restart", result => {

    if (!result.success) {
      message(result.message);
    } else {
      message("New game started!");
    }

  });

}

// ===============================
// MAKE FUNCTIONS AVAILABLE TO HTML
// ===============================

window.createRoom = createRoom;
window.joinRoom = joinRoom;
window.leaveRoom = leaveRoom;
window.copyCode = copyCode;
window.flipBoard = flipBoard;
window.restart = restart;

</script>

</body>
</html>`);
});

// ===============================
// START SERVER
// ===============================

async function startServer() {

  try {

    await initDatabase();

    server.listen(PORT, () => {

      console.log("================================");
      console.log("♟️ CHESS BATTLE ONLINE");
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

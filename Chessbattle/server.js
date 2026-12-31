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
const sql = process.env.DATABASE_URL
  ? neon(process.env.DATABASE_URL)
  : null;

const rooms = new Map();

const PIECES = {
  wk: "♔", wq: "♕", wr: "♖", wb: "♗", wn: "♘", wp: "♙",
  bk: "♚", bq: "♛", br: "♜", bb: "♝", bn: "♞", bp: "♟"
};

const PIECE_VALUES = {
  p: 100,
  n: 320,
  b: 330,
  r: 500,
  q: 900,
  k: 20000
};

/* =========================
   DATABASE
========================= */

async function initDatabase() {
  if (!sql) {
    console.log("DATABASE_URL missing. ELO and match history will not be saved.");
    return;
  }

  await sql`
    CREATE TABLE IF NOT EXISTS chess_players (
      player_id TEXT PRIMARY KEY,
      player_name TEXT NOT NULL DEFAULT 'Player',
      elo INTEGER NOT NULL DEFAULT 1000,
      games INTEGER NOT NULL DEFAULT 0,
      wins INTEGER NOT NULL DEFAULT 0,
      losses INTEGER NOT NULL DEFAULT 0,
      draws INTEGER NOT NULL DEFAULT 0,
      created_at TIMESTAMPTZ DEFAULT NOW()
    )
  `;

  await sql`
    CREATE TABLE IF NOT EXISTS chess_matches (
      id BIGSERIAL PRIMARY KEY,
      room_code TEXT,
      white_id TEXT,
      black_id TEXT,
      white_name TEXT,
      black_name TEXT,
      result TEXT,
      white_elo_before INTEGER,
      black_elo_before INTEGER,
      white_elo_after INTEGER,
      black_elo_after INTEGER,
      move_history JSONB,
      played_at TIMESTAMPTZ DEFAULT NOW()
    )
  `;

  console.log("Neon database connected and tables ready.");
}

async function getOrCreatePlayer(player) {
  const id = String(player?.id || "").slice(0, 100);
  const name = String(player?.name || "Player").trim().slice(0, 20) || "Player";

  if (!id) {
    throw new Error("Player ID missing.");
  }

  if (!sql) {
    return { player_id: id, player_name: name, elo: 1000 };
  }

  await sql`
    INSERT INTO chess_players (player_id, player_name)
    VALUES (${id}, ${name})
    ON CONFLICT (player_id)
    DO UPDATE SET player_name = EXCLUDED.player_name
  `;

  const rows = await sql`
    SELECT player_id, player_name, elo, games, wins, losses, draws
    FROM chess_players
    WHERE player_id = ${id}
  `;

  return rows[0];
}

async function getProfile(id) {
  if (!sql) {
    return {
      player_id: id,
      player_name: "Player",
      elo: 1000,
      games: 0,
      wins: 0,
      losses: 0,
      draws: 0
    };
  }

  const rows = await sql`
    SELECT player_id, player_name, elo, games, wins, losses, draws
    FROM chess_players
    WHERE player_id = ${id}
  `;

  return rows[0] || {
    player_id: id,
    player_name: "Player",
    elo: 1000,
    games: 0,
    wins: 0,
    losses: 0,
    draws: 0
  };
}

async function saveRatedResult(room) {
  if (!sql || room.ratedSaved || !room.game.isGameOver()) return;
  if (!room.whitePlayer || !room.blackPlayer) return;

  room.ratedSaved = true;

  try {
    const white = await getOrCreatePlayer(room.whitePlayer);
    const black = await getOrCreatePlayer(room.blackPlayer);

    const whiteBefore = Number(white.elo);
    const blackBefore = Number(black.elo);

    let result = "draw";
    let whiteScore = 0.5;

    if (room.game.isCheckmate()) {
      const loser = room.game.turn();

      if (loser === "w") {
        result = "black";
        whiteScore = 0;
      } else {
        result = "white";
        whiteScore = 1;
      }
    }

    const expectedWhite =
      1 / (1 + Math.pow(10, (blackBefore - whiteBefore) / 400));

    const expectedBlack =
      1 / (1 + Math.pow(10, (whiteBefore - blackBefore) / 400));

    const whiteAfter = Math.round(
      whiteBefore + 32 * (whiteScore - expectedWhite)
    );

    const blackAfter = Math.round(
      blackBefore + 32 * ((1 - whiteScore) - expectedBlack)
    );

    await sql`
      UPDATE chess_players
      SET
        elo = ${whiteAfter},
        games = games + 1,
        wins = wins + ${result === "white" ? 1 : 0},
        losses = losses + ${result === "black" ? 1 : 0},
        draws = draws + ${result === "draw" ? 1 : 0}
      WHERE player_id = ${white.player_id}
    `;

    await sql`
      UPDATE chess_players
      SET
        elo = ${blackAfter},
        games = games + 1,
        wins = wins + ${result === "black" ? 1 : 0},
        losses = losses + ${result === "white" ? 1 : 0},
        draws = draws + ${result === "draw" ? 1 : 0}
      WHERE player_id = ${black.player_id}
    `;

    await sql`
      INSERT INTO chess_matches (
        room_code,
        white_id,
        black_id,
        white_name,
        black_name,
        result,
        white_elo_before,
        black_elo_before,
        white_elo_after,
        black_elo_after,
        move_history
      )
      VALUES (
        ${room.code},
        ${white.player_id},
        ${black.player_id},
        ${white.player_name},
        ${black.player_name},
        ${result},
        ${whiteBefore},
        ${blackBefore},
        ${whiteAfter},
        ${blackAfter},
        ${JSON.stringify(room.game.history())}::jsonb
      )
    `;

    io.to(room.code).emit("ratingUpdate", {
      result,
      white: {
        id: white.player_id,
        name: white.player_name,
        before: whiteBefore,
        after: whiteAfter
      },
      black: {
        id: black.player_id,
        name: black.player_name,
        before: blackBefore,
        after: blackAfter
      }
    });

    console.log("Saved ranked match:", room.code);
  } catch (error) {
    console.error("Could not save ELO result:", error);
    room.ratedSaved = false;
  }
}

/* =========================
   PLAYER / ROOM HELPERS
========================= */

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
      white: room.whitePlayer
        ? room.whitePlayer.name
        : "Waiting",
      black: room.blackPlayer
        ? room.blackPlayer.name
        : "Waiting"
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

/* =========================
   API
========================= */

app.get("/api/health", (req, res) => {
  res.json({
    online: true,
    database: Boolean(sql),
    rooms: rooms.size
  });
});

app.get("/api/profile/:id", async (req, res) => {
  try {
    const profile = await getProfile(req.params.id);
    res.json(profile);
  } catch (error) {
    console.error(error);
    res.status(500).json({ error: "Could not load profile." });
  }
});

app.get("/api/leaderboard", async (req, res) => {
  if (!sql) {
    return res.json([]);
  }

  try {
    const players = await sql`
      SELECT player_id, player_name, elo, games, wins
      FROM chess_players
      ORDER BY elo DESC
      LIMIT 20
    `;

    res.json(players);
  } catch (error) {
    res.status(500).json({ error: "Could not load leaderboard." });
  }
});

app.get("/", (req, res) => {
  res.send(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Chess Battle</title>
<script src="/socket.io/socket.io.js"></script>

<style>
*{box-sizing:border-box}
body{
 margin:0;background:#101827;color:#f8fafc;
 font-family:Arial,sans-serif;
}
header{
 text-align:center;padding:18px;
 background:linear-gradient(130deg,#172554,#4c1d95);
}
header h1{margin:8px;font-size:30px}
header p{color:#dbeafe}
main{max-width:1050px;margin:auto;padding:14px}
.panel{
 background:#1e293b;border:1px solid #334155;
 border-radius:15px;padding:17px;margin:13px 0;
}
h2{color:#facc15;margin-top:0}
button,input{
 padding:12px;border:0;border-radius:9px;
 font-weight:bold;margin:4px;
}
button{background:#eab308;color:#111827;cursor:pointer}
button:hover{filter:brightness(1.15)}
button:disabled{opacity:.4;cursor:not-allowed}
input{background:#0f172a;color:white;border:1px solid #64748b}
#menu{text-align:center;padding:24px 12px}
#menu .logo{font-size:55px}
#game{display:none}
#board{
 display:grid;grid-template-columns:repeat(8,1fr);
 width:100%;max-width:590px;margin:auto;
 border:6px solid #854d0e;
 box-shadow:0 10px 30px #0007;
}
.square{
 aspect-ratio:1;display:flex;align-items:center;
 justify-content:center;position:relative;
 cursor:pointer;user-select:none;
 font-size:clamp(25px,6.5vw,58px);
}
.light{background:#f0d9b5}
.dark{background:#b58863}
.selected{box-shadow:inset 0 0 0 5px #facc15}
.target:after{
 content:"";position:absolute;width:25%;height:25%;
 border-radius:50%;background:#166534aa;
}
.capture:after{
 content:"";position:absolute;inset:4px;
 border:5px solid #16653499;border-radius:50%;
}
.white-piece{
 color:#fffdf4;
 text-shadow:1px 1px 1px #222,-1px -1px 1px #222,2px 3px 2px #333;
}
.black-piece{color:#171717;text-shadow:1px 1px 1px #fff7}
.layout{
 display:grid;grid-template-columns:minmax(0,1fr) 250px;
 gap:15px;align-items:start;
}
#status{font-size:19px;font-weight:bold;margin:12px 0}
#history{
 height:230px;overflow:auto;background:#0f172a;
 border-radius:9px;padding:10px;line-height:1.8;
 font-family:monospace;
}
#notice{color:#facc15;min-height:24px}
#roomCode{font-size:30px;letter-spacing:5px;color:#4ade80}
.small{color:#cbd5e1;font-size:13px}
.mode-grid{
 display:grid;grid-template-columns:repeat(3,1fr);
 gap:10px;max-width:750px;margin:20px auto;
}
.mode-card{
 background:#0f172a;border:1px solid #475569;
 border-radius:12px;padding:15px;
}
.mode-card button{width:100%}
#leaderboard{text-align:left;max-width:500px;margin:auto}
.leader-row{
 display:flex;justify-content:space-between;
 padding:9px;border-bottom:1px solid #334155;
}
.stat{color:#4ade80;font-weight:bold}
@media(max-width:700px){
 .layout{grid-template-columns:1fr}
 #history{height:130px}
 header h1{font-size:24px}
 main{padding:8px}
 .mode-grid{grid-template-columns:1fr}
}
</style>
</head>

<body>
<header>
 <div style="font-size:40px">♔ ♕ ♖ ♗ ♘ ♙</div>
 <h1>♟️ CHESS BATTLE</h1>
 <p>Play online, challenge the bot, or play together!</p>
</header>

<main>

<div class="panel" id="menu">
 <div class="logo">♔ ♕ ♖ ♗ ♘ ♙</div>
 <h1>READY TO PLAY?</h1>

 <p>Your player name:</p>
 <input id="playerName" maxlength="20" placeholder="Enter your name">

 <p class="stat" id="myElo">🏆 ELO: 1000</p>
 <p class="small" id="myStats">Loading your profile...</p>

 <div class="mode-grid">
  <div class="mode-card">
   <h2>🌐 ONLINE</h2>
   <p>Play a friend anywhere.</p>
   <button onclick="createRoom()">➕ Create Room</button>
   <div style="margin-top:10px">
    <input id="joinCode" placeholder="ROOM CODE" maxlength="6"
     style="width:130px;text-transform:uppercase">
    <button onclick="joinRoom()">Join</button>
   </div>
   <p class="small">Ranked matches update ELO.</p>
  </div>

  <div class="mode-card">
   <h2>🤖 VS BOT</h2>
   <p>Challenge the computer.</p>
   <button onclick="startLocal('bot')">Play vs Bot</button>
   <p class="small">Bot plays as Black.</p>
  </div>

  <div class="mode-card">
   <h2>🛋️ COUCH</h2>
   <p>Two players, one device.</p>
   <button onclick="startLocal('couch')">Two Players</button>
   <p class="small">Take turns on the same board.</p>
  </div>
 </div>

 <div class="panel">
  <h2>🏆 ELO LEADERBOARD</h2>
  <div id="leaderboard">Loading leaderboard...</div>
  <button onclick="loadLeaderboard()">🔄 Refresh</button>
 </div>

 <p id="menuMessage"></p>
</div>

<div id="game">
 <div class="panel">
  <h2 id="modeTitle">♟️ Chess Game</h2>
  <div id="onlineInfo" style="display:none">
   <div>Room code:</div>
   <div id="roomCode">------</div>
   <button onclick="copyCode()">📋 Copy Code</button>
   <p id="connection">Connecting...</p>
   <p id="players">Waiting for players...</p>
  </div>
  <div id="localInfo" style="display:none">
   <p id="localDescription"></p>
  </div>
 </div>

 <div class="panel">
  <div id="status">White to move</div>
  <div id="notice"></div>

  <div class="layout">
   <div>
    <div id="board"></div>
    <div style="text-align:center;margin-top:12px">
     <button onclick="flipBoard()">🔃 Flip Board</button>
     <button onclick="restart()">🔄 Restart</button>
    </div>
   </div>

   <div>
    <h2>📜 Move History</h2>
    <div id="history">No moves yet.</div>
    <p class="small">Tap a piece, then tap a highlighted square.</p>
    <p class="small">🟢 Dots = legal moves.</p>
    <p class="small">🟢 Rings = captures.</p>
   </div>
  </div>
 </div>

 <div class="panel">
  <h2>👑 Player</h2>
  <p id="yourColor">Your colour: --</p>
  <p id="turnInfo">Waiting...</p>
  <button onclick="leaveRoom()">🏠 Leave Game</button>
 </div>
</div>

</main>

<script type="module">
import {Chess} from "https://cdn.jsdelivr.net/npm/chess.js@1.4.0/+esm";

const socket = io();

let game = new Chess();
let roomCode = "";
let myColor = "";
let selected = null;
let legalMoves = [];
let flipped = false;
let gameStarted = false;
let busy = false;
let mode = "";
let playerId = localStorage.getItem("chess_player_id");

if (!playerId) {
 playerId = crypto.randomUUID
  ? crypto.randomUUID()
  : "player-" + Math.random().toString(36).slice(2) + Date.now();
 localStorage.setItem("chess_player_id", playerId);
}

const glyph = {
 wk:"♔",wq:"♕",wr:"♖",wb:"♗",wn:"♘",wp:"♙",
 bk:"♚",bq:"♛",br:"♜",bb:"♝",bn:"♞",bp:"♟"
};

const PIECE_VALUES = {
 p:100,n:320,b:330,r:500,q:900,k:20000
};

function player() {
 const name = document.getElementById("playerName").value.trim() || "Player";
 localStorage.setItem("chess_player_name", name);
 return {id:playerId,name};
}

document.getElementById("playerName").value =
 localStorage.getItem("chess_player_name") || "";

function message(text) {
 document.getElementById("notice").textContent = text;
}

function menuMessage(text) {
 document.getElementById("menuMessage").textContent = text;
}

async function loadProfile() {
 try {
  const response = await fetch("/api/profile/" + encodeURIComponent(playerId));
  const profile = await response.json();

  document.getElementById("myElo").textContent =
   "🏆 ELO: " + (profile.elo ?? 1000);

  document.getElementById("myStats").textContent =
   "Games: " + (profile.games ?? 0) +
   " · Wins: " + (profile.wins ?? 0) +
   " · Losses: " + (profile.losses ?? 0) +
   " · Draws: " + (profile.draws ?? 0);
 } catch {
  document.getElementById("myStats").textContent =
   "Profile unavailable.";
 }
}

async function loadLeaderboard() {
 const el = document.getElementById("leaderboard");

 try {
  const response = await fetch("/api/leaderboard");
  const players = await response.json();

  if (!players.length) {
   el.textContent = "No ranked players yet.";
   return;
  }

  el.innerHTML = "";

  players.forEach((p, index) => {
   const row = document.createElement("div");
   row.className = "leader-row";

   const name = document.createElement("span");
   name.textContent = (index + 1) + ". " + p.player_name;

   const rating = document.createElement("strong");
   rating.textContent = p.elo + " ELO";

   row.append(name, rating);
   el.appendChild(row);
  });
 } catch {
  el.textContent = "Could not load leaderboard.";
 }
}

loadProfile();
loadLeaderboard();

/* =========================
   ONLINE MODE
========================= */

function createRoom() {
 menuMessage("Creating room...");

 socket.emit("createRoom", player(), result => {
  if (!result.success) {
   menuMessage(result.message);
   return;
  }

  startOnline(result);
 });
}

function joinRoom() {
 const code = document.getElementById("joinCode")
  .value.trim().toUpperCase();

 if (code.length !== 6) {
  menuMessage("Enter a 6-character room code.");
  return;
 }

 menuMessage("Joining room...");

 socket.emit("joinRoom", {
  code,
  player: player()
 }, result => {
  if (!result.success) {
   menuMessage(result.message);
   return;
  }

  startOnline(result);
 });
}

function startOnline(data) {
 mode = "online";
 roomCode = data.code;
 myColor = data.color;
 gameStarted = true;
 selected = null;
 legalMoves = [];
 busy = false;

 document.getElementById("menu").style.display = "none";
 document.getElementById("game").style.display = "block";
 document.getElementById("onlineInfo").style.display = "block";
 document.getElementById("localInfo").style.display = "none";
 document.getElementById("modeTitle").textContent =
  "🌐 ONLINE RANKED CHESS";

 document.getElementById("roomCode").textContent = roomCode;
 document.getElementById("yourColor").textContent =
  "Your colour: " + (myColor === "w" ? "⚪ White" : "⚫ Black");

 flipped = myColor === "b";
 updateState(data.state);
}

/* =========================
   LOCAL MODES
========================= */

function startLocal(selectedMode) {
 mode = selectedMode;
 game = new Chess();
 gameStarted = true;
 roomCode = "";
 myColor = "w";
 selected = null;
 legalMoves = [];
 busy = false;
 flipped = false;

 document.getElementById("menu").style.display = "none";
 document.getElementById("game").style.display = "block";
 document.getElementById("onlineInfo").style.display = "none";
 document.getElementById("localInfo").style.display = "block";

 if (mode === "bot") {
  document.getElementById("modeTitle").textContent = "🤖 VS COMPUTER";
  document.getElementById("localDescription").textContent =
   "You are White. The computer is Black.";
  document.getElementById("yourColor").textContent = "You: ⚪ White · Bot: ⚫ Black";
 } else {
  document.getElementById("modeTitle").textContent = "🛋️ COUCH MODE";
  document.getElementById("localDescription").textContent =
   "Two players share this device. Take turns!";
  document.getElementById("yourColor").textContent =
   "⚪ White and ⚫ Black share this board.";
 }

 updateLocalState();
}

function localMove(from, to, promotion = "q") {
 try {
  const result = game.move({from,to,promotion});
  if (!result) return false;

  updateLocalState();
  return true;
 } catch {
  return false;
 }
}

/* =========================
   BOT AI
========================= */

function evaluateBoard(position) {
 if (position.isCheckmate()) {
  return position.turn() === "b" ? -100000 : 100000;
 }

 if (position.isDraw()) return 0;

 let score = 0;

 for (const row of position.board()) {
  for (const piece of row) {
   if (!piece) continue;

   const value = PIECE_VALUES[piece.type] || 0;
   score += piece.color === "b" ? value : -value;
  }
 }

 return score;
}

function minimax(position, depth, alpha, beta) {
 if (depth === 0 || position.isGameOver()) {
  return evaluateBoard(position);
 }

 const moves = position.moves({verbose:true});

 if (position.turn() === "b") {
  let best = -Infinity;

  for (const move of moves) {
   position.move(move);
   const score = minimax(position, depth - 1, alpha, beta);
   position.undo();

   best = Math.max(best, score);
   alpha = Math.max(alpha, score);

   if (beta <= alpha) break;
  }

  return best;
 } else {
  let best = Infinity;

  for (const move of moves) {
   position.move(move);
   const score = minimax(position, depth - 1, alpha, beta);
   position.undo();

   best = Math.min(best, score);
   beta = Math.min(beta, score);

   if (beta <= alpha) break;
  }

  return best;
 }
}

function botMove() {
 if (!gameStarted || mode !== "bot" || game.isGameOver()) return;
 if (game.turn() !== "b") return;

 busy = true;
 message("🤖 The computer is thinking...");

 setTimeout(() => {
  const moves = game.moves({verbose:true});
  if (!moves.length) {
   busy = false;
   updateLocalState();
   return;
  }

  let bestScore = -Infinity;
  let bestMoves = [];

  for (const move of moves) {
   game.move(move);

   const score = minimax(game, 1, -Infinity, Infinity);

   game.undo();

   if (score > bestScore) {
    bestScore = score;
    bestMoves = [move];
   } else if (score === bestScore) {
    bestMoves.push(move);
   }
  }

  const chosen = bestMoves[
   Math.floor(Math.random() * bestMoves.length)
  ];

  if (chosen) {
   game.move({
    from: chosen.from,
    to: chosen.to,
    promotion: chosen.promotion || "q"
   });
  }

  busy = false;
  message("Your turn!");
  updateLocalState();
 }, 350);
}

/* =========================
   BOARD AND GAME STATE
========================= */

function updateState(state) {
 if (!gameStarted || mode !== "online" || !state) return;

 game.load(state.fen);
 selected = null;
 legalMoves = [];
 busy = false;

 document.getElementById("players").textContent =
  "⚪ White: " + state.players.white +
  "  |  ⚫ Black: " + state.players.black;

 document.getElementById("connection").textContent =
  "🌐 Connected to room " + roomCode;

 updateStatus(state);
 updateHistory(state.history);
 render();
}

function updateLocalState() {
 if (!gameStarted || mode === "online") return;

 const state = {
  turn: game.turn(),
  check: game.isCheck(),
  checkmate: game.isCheckmate(),
  stalemate: game.isStalemate(),
  draw: game.isDraw(),
  finished: game.isGameOver()
 };

 updateStatus(state);
 updateHistory(game.history());
 render();
}

function updateStatus(state) {
 const status = document.getElementById("status");

 if (state.checkmate) {
  status.textContent =
   "🏆 CHECKMATE! " +
   (state.turn === "w" ? "Black" : "White") + " wins!";
 } else if (state.stalemate) {
  status.textContent = "🤝 DRAW! Stalemate.";
 } else if (state.draw) {
  status.textContent = "🤝 DRAW!";
 } else {
  status.textContent =
   (state.turn === "w" ? "⚪ White" : "⚫ Black") +
   " to move" + (state.check ? " · 🚨 CHECK!" : "");
 }

 if (mode === "online") {
  document.getElementById("turnInfo").textContent =
   state.finished ? "Game finished." :
   state.turn === myColor ? "🟢 It is YOUR turn!" :
   "⏳ Waiting for opponent...";
 } else if (mode === "bot") {
  document.getElementById("turnInfo").textContent =
   state.finished ? "Game finished." :
   state.turn === "w" ? "🟢 Your turn!" : "🤖 Bot's turn...";
 } else {
  document.getElementById("turnInfo").textContent =
   state.turn === "w" ? "⚪ White's turn." : "⚫ Black's turn.";
 }
}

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

function render() {
 if (!gameStarted) return;

 const el = document.getElementById("board");
 el.innerHTML = "";

 const board = game.board();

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
  div.className = "square " +
   ((row + col) % 2 ? "dark" : "light");

  if (selected === square) div.classList.add("selected");

  const target = legalMoves.find(m => m.to === square);
  if (target) {
   div.classList.add(target.captured ? "capture" : "target");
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

function clickSquare(square) {
 if (!gameStarted || busy || game.isGameOver()) return;

 if (mode === "online" && game.turn() !== myColor) return;
 if (mode === "bot" && game.turn() === "b") return;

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
     ["q","r","b","n"].includes(p) ? p : "q"
    );
   } else {
    sendMove(selected, square);
   }

   return;
  }
 }

 if (piece && piece.color === game.turn()) {
  selected = square;
  legalMoves = game.moves({square,verbose:true});
 } else {
  selected = null;
  legalMoves = [];
 }

 render();
}

function sendMove(from, to, promotion = "q") {
 if (busy) return;

 if (mode === "online") {
  busy = true;

  socket.emit("move", {from,to,promotion}, result => {
   busy = false;
   if (!result.success) message(result.message);
  });

  selected = null;
  legalMoves = [];
  render();
  return;
 }

 const movedColor = game.turn();

 if (!localMove(from, to, promotion)) {
  message("Invalid move.");
  return;
 }

 selected = null;
 legalMoves = [];

 if (mode === "bot" && movedColor === "w" && !game.isGameOver()) {
  botMove();
 }
}

/* =========================
   GAME CONTROLS
========================= */

function flipBoard() {
 flipped = !flipped;
 render();
}

function restart() {
 if (!confirm("Start a new game?")) return;

 if (mode === "online") {
  socket.emit("restart", result => {
   if (!result.success) message(result.message);
   else message("New game started!");
  });
 } else {
  game = new Chess();
  selected = null;
  legalMoves = [];
  busy = false;
  updateLocalState();
  message("New game started!");
 }
}

function leaveRoom() {
 if (mode === "online") {
  socket.emit("leaveRoom");
 }

 gameStarted = false;
 mode = "";
 roomCode = "";
 myColor = "";
 selected = null;
 legalMoves = [];
 busy = false;

 document.getElementById("game").style.display = "none";
 document.getElementById("menu").style.display = "block";

 loadProfile();
 loadLeaderboard();
 menuMessage("You left the game.");
}

function copyCode() {
 if (!roomCode) return;

 navigator.clipboard.writeText(roomCode)
  .then(() => message("Room code copied!"))
  .catch(() => message("Your room code is " + roomCode));
}

/* =========================
   SOCKET EVENTS
========================= */

socket.on("gameState", updateState);
socket.on("notice", message);

socket.on("connect", () => {
 const connection = document.getElementById("connection");
 if (connection) connection.textContent = "🟢 Server connected";
});

socket.on("disconnect", () => {
 const connection = document.getElementById("connection");
 if (connection) connection.textContent = "🔴 Server disconnected";
 message("Connection lost. Reconnecting...");
});

socket.on("ratingUpdate", data => {
 const me = data.white.id === playerId
  ? data.white
  : data.black;

 const change = me.after - me.before;
 const sign = change >= 0 ? "+" : "";

 message(
  "🏆 Ranked result saved! Your ELO: " +
  me.before + " → " + me.after +
  " (" + sign + change + ")"
 );

 loadProfile();
 loadLeaderboard();
});

/* =========================
   GLOBAL BUTTON FUNCTIONS
========================= */

window.createRoom = createRoom;
window.joinRoom = joinRoom;
window.startLocal = startLocal;
window.leaveRoom = leaveRoom;
window.copyCode = copyCode;
window.flipBoard = flipBoard;
window.restart = restart;

</script>
</body>
</html>`);
});

/* =========================
   SOCKET.IO MULTIPLAYER
========================= */

io.on("connection", socket => {

  socket.on("createRoom", async (player, callback = () => {}) => {
    try {
      const profile = await getOrCreatePlayer(player);
      const code = makeCode();

      const room = {
        code,
        game: new Chess(),
        white: socket.id,
        black: null,
        whitePlayer: {
          id: profile.player_id,
          name: profile.player_name
        },
        blackPlayer: null,
        ratedSaved: false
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
    } catch (error) {
      console.error(error);
      callback({ success: false, message: "Could not create room." });
    }
  });

  socket.on("joinRoom", async (data, callback = () => {}) => {
    try {
      const code = String(data?.code || "").trim().toUpperCase();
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

      const profile = await getOrCreatePlayer(data.player);

      room.black = socket.id;
      room.blackPlayer = {
        id: profile.player_id,
        name: profile.player_name
      };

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
    } catch (error) {
      console.error(error);
      callback({ success: false, message: "Could not join room." });
    }
  });

  socket.on("move", async (data, callback = () => {}) => {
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

    if (!color || room[color === "w" ? "white" : "black"] !== socket.id) {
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
      room.game.move({
        from: data.from,
        to: data.to,
        promotion: data.promotion || "q"
      });

      callback({ success: true });
      broadcast(room);

      if (room.game.isGameOver()) {
        await saveRatedResult(room);
      }
    } catch (error) {
      callback({ success: false, message: "Invalid move." });
    }
  });

  socket.on("restart", (callback = () => {}) => {
    const room = rooms.get(socket.data.room);

    if (!room) {
      return callback({ success: false, message: "Room not found." });
    }

    room.game = new Chess();
    room.ratedSaved = false;

    broadcast(room);
    callback({ success: true });
  });

  socket.on("leaveRoom", () => {
    removePlayerFromRoom(socket);
  });

  socket.on("disconnect", () => {
    removePlayerFromRoom(socket);
  });

  function removePlayerFromRoom(playerSocket) {
    const code = playerSocket.data.room;
    const room = rooms.get(code);

    if (!room) return;

    if (room.white === playerSocket.id) {
      room.white = null;
    }

    if (room.black === playerSocket.id) {
      room.black = null;
    }

    playerSocket.leave(code);
    playerSocket.data.room = null;
    playerSocket.data.color = null;

    if (!room.white && !room.black) {
      rooms.delete(code);
    } else {
      broadcast(room);
      io.to(code).emit("notice", "A player left the room.");
    }
  }
});

/* =========================
   START SERVER
========================= */

async function startServer() {
  try {
    await initDatabase();
  } catch (error) {
    console.error("Database setup failed:", error.message);
  }

  server.listen(PORT, () => {
    console.log("================================");
    console.log("♟️ CHESS BATTLE");
    console.log("Server running on port " + PORT);
    console.log("Open http://localhost:" + PORT);
    console.log("Neon ELO: " + (sql ? "ENABLED" : "DISABLED"));
    console.log("================================");
  });
}

startServer();

const express = require('express');
const { WebSocketServer } = require('ws');
const cors = require('cors');
const http = require('http');

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

// ============ IN-MEMORY DATABASE ============
// (Data tersimpan selama server nyala, persisten via JSON file)
const fs = require('fs');
const DB_FILE = './db.json';

function loadDB() {
  try {
    if (fs.existsSync(DB_FILE)) {
      return JSON.parse(fs.readFileSync(DB_FILE, 'utf8'));
    }
  } catch(e) {}
  return { users: {}, messages: {} };
}

function saveDB() {
  try {
    fs.writeFileSync(DB_FILE, JSON.stringify(db, null, 2));
  } catch(e) {}
}

let db = loadDB();
// db.users = { username: { nick, passwordHash, online, lastSeen } }
// db.messages = { "user1:user2": [ {from, to, text, ts, read} ] }

// Save every 10 seconds
setInterval(saveDB, 10000);

// ============ WEBSOCKET CLIENTS ============
// { username -> ws }
const clients = new Map();

function broadcast(data) {
  const msg = JSON.stringify(data);
  clients.forEach((ws) => {
    if (ws.readyState === 1) ws.send(msg);
  });
}

function sendTo(username, data) {
  const ws = clients.get(username.toLowerCase());
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(data));
}

// ============ CONV KEY ============
function convKey(a, b) {
  return [a.toLowerCase(), b.toLowerCase()].sort().join(':');
}

// ============ WEBSOCKET HANDLER ============
wss.on('connection', (ws) => {
  let myUsername = null;

  ws.on('message', (raw) => {
    let data;
    try { data = JSON.parse(raw); } catch(e) { return; }

    const { type } = data;

    // --- AUTH ---
    if (type === 'auth') {
      const { username, password } = data;
      const PASS = '151210Oke';
      if (password !== PASS) {
        ws.send(JSON.stringify({ type: 'auth_fail', msg: 'ACCESS DENIED. INVALID CODE.' }));
        return;
      }
      const ukey = username.toLowerCase();
      const user = Object.entries(db.users).find(([k]) => k.toLowerCase() === ukey);
      if (!user) {
        ws.send(JSON.stringify({ type: 'auth_fail', msg: 'USER NOT FOUND. REGISTER FIRST.' }));
        return;
      }
      myUsername = user[0];
      clients.set(myUsername.toLowerCase(), ws);
      db.users[myUsername].online = true;
      db.users[myUsername].lastSeen = Date.now();
      // Send success + full data
      const ck = Object.keys(db.messages)
        .filter(k => k.includes(myUsername.toLowerCase()))
        .reduce((acc, k) => { acc[k] = db.messages[k]; return acc; }, {});
      ws.send(JSON.stringify({
        type: 'auth_ok',
        me: { username: myUsername, nick: db.users[myUsername].nick },
        messages: ck
      }));
      // Broadcast user online
      broadcast({ type: 'user_status', username: myUsername, online: true });
      return;
    }

    // --- REGISTER ---
    if (type === 'register') {
      const { username, password } = data;
      const PASS = '151210Oke';
      if (password !== PASS) {
        ws.send(JSON.stringify({ type: 'register_fail', msg: 'ACCESS DENIED. INVALID CODE.' }));
        return;
      }
      if (!username || username.length < 2) {
        ws.send(JSON.stringify({ type: 'register_fail', msg: 'USERNAME TOO SHORT.' }));
        return;
      }
      if (!/^[a-zA-Z0-9_]+$/.test(username)) {
        ws.send(JSON.stringify({ type: 'register_fail', msg: 'Only letters, numbers, underscore.' }));
        return;
      }
      const ukey = username.toLowerCase();
      const exists = Object.keys(db.users).some(k => k.toLowerCase() === ukey);
      if (exists) {
        ws.send(JSON.stringify({ type: 'register_fail', msg: 'USERNAME TAKEN. CHOOSE ANOTHER.' }));
        return;
      }
      db.users[username] = { nick: username, online: true, lastSeen: Date.now() };
      myUsername = username;
      clients.set(myUsername.toLowerCase(), ws);
      saveDB();
      ws.send(JSON.stringify({
        type: 'auth_ok',
        me: { username, nick: username },
        messages: {}
      }));
      broadcast({ type: 'user_status', username, online: true });
      return;
    }

    if (!myUsername) return;

    // --- SEND MESSAGE ---
    if (type === 'send_msg') {
      const { to, text } = data;
      if (!to || !text || !text.trim()) return;
      if (!db.users[to] && !Object.keys(db.users).find(k => k.toLowerCase() === to.toLowerCase())) return;
      const realTo = Object.keys(db.users).find(k => k.toLowerCase() === to.toLowerCase()) || to;
      const msg = { from: myUsername, to: realTo, text: text.trim(), ts: Date.now(), read: false };
      const ck = convKey(myUsername, realTo);
      if (!db.messages[ck]) db.messages[ck] = [];
      db.messages[ck].push(msg);
      saveDB();
      // Send to both
      const payload = { type: 'new_msg', convKey: ck, msg };
      sendTo(myUsername, payload);
      sendTo(realTo, payload);
      return;
    }

    // --- SEARCH USER ---
    if (type === 'search') {
      const { query } = data;
      if (!query) return;
      const q = query.toLowerCase();
      const results = Object.entries(db.users)
        .filter(([k, u]) => k.toLowerCase() !== myUsername.toLowerCase() &&
          (k.toLowerCase().includes(q) || (u.nick||'').toLowerCase().includes(q)))
        .slice(0, 8)
        .map(([k, u]) => ({
          username: k, nick: u.nick,
          online: u.online && (Date.now() - u.lastSeen < 10000)
        }));
      ws.send(JSON.stringify({ type: 'search_results', results }));
      return;
    }

    // --- MARK READ ---
    if (type === 'mark_read') {
      const { from } = data;
      const ck = convKey(myUsername, from);
      if (db.messages[ck]) {
        db.messages[ck].forEach(m => {
          if (m.to.toLowerCase() === myUsername.toLowerCase()) m.read = true;
        });
        saveDB();
      }
      return;
    }

    // --- CHANGE NICK ---
    if (type === 'change_nick') {
      const { nick } = data;
      if (!nick || nick.length < 2) return;
      if (!/^[a-zA-Z0-9_]+$/.test(nick)) return;
      db.users[myUsername].nick = nick;
      saveDB();
      ws.send(JSON.stringify({ type: 'nick_changed', nick }));
      broadcast({ type: 'user_nick', username: myUsername, nick });
      return;
    }

    // --- PING (keep alive) ---
    if (type === 'ping') {
      if (db.users[myUsername]) {
        db.users[myUsername].lastSeen = Date.now();
        db.users[myUsername].online = true;
      }
      ws.send(JSON.stringify({ type: 'pong' }));
      return;
    }

    // --- GET USERS LIST (for chat list) ---
    if (type === 'get_users') {
      const list = Object.entries(db.users).map(([k, u]) => ({
        username: k, nick: u.nick,
        online: u.online && (Date.now() - u.lastSeen < 10000)
      }));
      ws.send(JSON.stringify({ type: 'users_list', users: list }));
      return;
    }
  });

  ws.on('close', () => {
    if (myUsername) {
      clients.delete(myUsername.toLowerCase());
      if (db.users[myUsername]) {
        db.users[myUsername].online = false;
        db.users[myUsername].lastSeen = Date.now();
      }
      saveDB();
      broadcast({ type: 'user_status', username: myUsername, online: false });
    }
  });

  ws.on('error', () => {
    if (myUsername) clients.delete(myUsername.toLowerCase());
  });
});

// ============ HTTP ROUTES ============
app.get('/', (req, res) => {
  res.send('CYBER//CHAT Server Online ⚡');
});

app.get('/health', (req, res) => {
  res.json({ status: 'ok', users: Object.keys(db.users).length });
});

// ============ START ============
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log('CYBER//CHAT server running on port ' + PORT);
});

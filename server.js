const WebSocket = require('ws');
const Database = require('better-sqlite3');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;

const db = new Database('linkgram.db');
db.pragma('journal_mode = WAL');

db.exec(`
CREATE TABLE IF NOT EXISTS users (
  login TEXT PRIMARY KEY,
  pass_hash TEXT NOT NULL,
  profile TEXT NOT NULL,
  balance INTEGER NOT NULL,
  settings TEXT NOT NULL,
  nft_counters TEXT NOT NULL,
  gifts TEXT NOT NULL,
  created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS sessions (
  token TEXT PRIMARY KEY,
  login TEXT NOT NULL,
  created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS messages (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  chat_id TEXT NOT NULL,
  user_login TEXT NOT NULL,
  type TEXT NOT NULL,
  payload TEXT NOT NULL,
  t INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_msgs_chat ON messages(chat_id, id);
`);

function hashPass(p){ return crypto.createHash('sha256').update(p).digest('hex'); }
function makeToken(){ return crypto.randomBytes(24).toString('hex'); }
function send(ws, obj){ if(ws.readyState===1) ws.send(JSON.stringify(obj)); }

const wss = new WebSocket.Server({ port: PORT });
const rooms = {};

wss.on('connection', ws => {
  ws.user = null;
  ws.chatId = null;

  ws.on('message', raw => {
    let data;
    try { data = JSON.parse(raw); } catch { return; }

    /* регистрация */
    if(data.type==='register'){
      const login = String(data.login||'').trim().toLowerCase();
      const pass = String(data.pass||'');
      if(login.length<3 || pass.length<4){ send(ws,{type:'auth_error',msg:'Логин мин. 3, пароль мин. 4'}); return; }
      const exists = db.prepare('SELECT 1 FROM users WHERE login=?').get(login);
      if(exists){ send(ws,{type:'auth_error',msg:'Логин уже занят'}); return; }

      const profile = {
        name: login,
        username: login,
        number: '#' + Math.floor(1000 + Math.random()*9000),
        bio: 'Привет! Это мой профиль в LinkGram 🎄',
        avatar: '',
        frame: 'none'
      };
      db.prepare('INSERT INTO users (login,pass_hash,profile,balance,settings,nft_counters,gifts,created_at) VALUES (?,?,?,?,?,?,?,?)')
        .run(login, hashPass(pass), JSON.stringify(profile), 1000000, JSON.stringify({snow:true,snowDensity:60,sound:true,vibro:false}), '{}', '[]', Date.now());

      const token = makeToken();
      db.prepare('INSERT INTO sessions (token,login,created_at) VALUES (?,?,?)').run(token, login, Date.now());
      send(ws,{type:'auth_ok', login, token});
      return;
    }

    /* вход */
    if(data.type==='login'){
      const login = String(data.login||'').trim().toLowerCase();
      const pass = String(data.pass||'');
      const u = db.prepare('SELECT * FROM users WHERE login=?').get(login);
      if(!u || u.pass_hash !== hashPass(pass)){ send(ws,{type:'auth_error',msg:'Неверный логин или пароль'}); return; }
      const token = makeToken();
      db.prepare('INSERT INTO sessions (token,login,created_at) VALUES (?,?,?)').run(token, login, Date.now());
      send(ws,{type:'auth_ok', login, token});
      return;
    }

    /* восстановление */
    if(data.type==='restore'){
      const s = db.prepare('SELECT login FROM sessions WHERE token=?').get(data.token);
      if(!s){ send(ws,{type:'auth_error',msg:'Сессия истекла'}); return; }
      const u = db.prepare('SELECT * FROM users WHERE login=?').get(s.login);
      if(!u){ send(ws,{type:'auth_error',msg:'Аккаунт не найден'}); return; }
      ws.user = u.login;
      send(ws,{type:'auth_ok', login:u.login, token:data.token, state:{
        profile: JSON.parse(u.profile),
        balance: u.balance,
        settings: JSON.parse(u.settings),
        nftCounters: JSON.parse(u.nft_counters),
        gifts: JSON.parse(u.gifts)
      }});
      return;
    }

    if(!ws.user) return;

    /* поиск пользователей по юзу */
    if(data.type==='search_users'){
      const q = String(data.q||'').trim().toLowerCase().replace(/^@/,'');
      if(!q){ send(ws,{type:'search_results', users:[]}); return; }
      const rows = db.prepare(
        "SELECT login, profile FROM users WHERE login LIKE ? AND login != ? LIMIT 20"
      ).all(q + '%', ws.user);
      send(ws,{type:'search_results', users: rows.map(r=>{
        const p = JSON.parse(r.profile);
        return { login: r.login, name: p.name, avatar: p.avatar||'' };
      })});
      return;
    }

    /* найти или создать чат с пользователем */
    if(data.type==='find_or_create_chat'){
      const target = String(data.target||'').trim().toLowerCase();
      if(!target || target===ws.user){ send(ws,{type:'chat_error', msg:'Неверный собеседник'}); return; }
      const exists = db.prepare('SELECT 1 FROM users WHERE login=?').get(target);
      if(!exists){ send(ws,{type:'chat_error', msg:'Пользователь @'+target+' не найден'}); return; }
      const chatId = 'chat_' + [ws.user, target].sort().join('_');
      send(ws,{type:'chat_ready', chatId, target});
      return;
    }

    if(data.type==='join'){
      ws.chatId = data.chatId;
      (rooms[data.chatId] = rooms[data.chatId] || new Set()).add(ws);
      broadcastExcept(data.chatId, ws, {type:'presence', user:ws.user, online:true});
      const rows = db.prepare('SELECT * FROM messages WHERE chat_id=? ORDER BY id ASC LIMIT 200').all(data.chatId);
      send(ws,{type:'history', chatId:data.chatId, messages:rows.map(r=>({who: r.user_login===ws.user?'me':'them', ...JSON.parse(r.payload), t:r.t}))});
      return;
    }

    if(data.type==='msg'){
      const t = Date.now();
      db.prepare('INSERT INTO messages (chat_id,user_login,type,payload,t) VALUES (?,?,?,?,?)')
        .run(data.chatId, ws.user, 'text', JSON.stringify({text:data.text}), t);
      broadcastExcept(data.chatId, ws, {type:'msg', chatId:data.chatId, user:ws.user, text:data.text, t});
      return;
    }

    if(data.type==='gift'){
      const t = Date.now();
      db.prepare('INSERT INTO messages (chat_id,user_login,type,payload,t) VALUES (?,?,?,?,?)')
        .run(data.chatId, ws.user, 'gift', JSON.stringify(data.gift), t);
      broadcastExcept(data.chatId, ws, {type:'gift', chatId:data.chatId, user:ws.user, gift:data.gift, t});
      return;
    }

    if(data.type==='save_profile'){
      var p = data.profile || {};
      p.username = ws.user;
      db.prepare('UPDATE users SET profile=?, balance=?, settings=?, nft_counters=?, gifts=? WHERE login=?')
        .run(JSON.stringify(p), data.balance, JSON.stringify(data.settings),
             JSON.stringify(data.nftCounters||{}), JSON.stringify(data.gifts||[]), ws.user);
      return;
    }
  });

  ws.on('close', () => {
    if(ws.chatId && rooms[ws.chatId]){
      rooms[ws.chatId].delete(ws);
      broadcastExcept(ws.chatId, ws, {type:'presence', user:ws.user, online:false});
    }
  });
});

function broadcastExcept(chatId, except, obj){
  const set = rooms[chatId];
  if(!set) return;
  const str = JSON.stringify(obj);
  set.forEach(c => { if(c!==except && c.readyState===1) c.send(str); });
}

console.log('✅ LinkGram WS + DB server on port ' + PORT);

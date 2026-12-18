const WebSocket = require('ws');
const PORT = process.env.PORT || 8080;

const wss = new WebSocket.Server({ port: PORT });
const rooms = {};

wss.on('connection', ws => {
  console.log('Новое подключение');

  ws.on('message', raw => {
    let data;
    try { data = JSON.parse(raw); } catch { return; }

    if (data.type === 'join') {
      ws.chatId = data.chatId;
      ws.user = data.user || 'anon';
      (rooms[data.chatId] = rooms[data.chatId] || new Set()).add(ws);
      broadcast(data.chatId, { type:'presence', user: ws.user, online: true });
    }

    if (data.type === 'msg') {
      broadcast(data.chatId, {
        type: 'msg',
        chatId: data.chatId,
        user: ws.user,
        text: data.text,
        t: Date.now()
      });
    }

    if (data.type === 'gift') {
      broadcast(data.chatId, {
        type: 'gift',
        chatId: data.chatId,
        user: ws.user,
        gift: data.gift,
        t: Date.now()
      });
    }
  });

  ws.on('close', () => {
    if (ws.chatId && rooms[ws.chatId]) {
      rooms[ws.chatId].delete(ws);
      broadcast(ws.chatId, { type:'presence', user: ws.user, online: false });
    }
  });
});

function broadcast(chatId, obj){
  const set = rooms[chatId];
  if(!set) return;
  const str = JSON.stringify(obj);
  set.forEach(c => { if(c.readyState === 1) c.send(str); });
}

console.log('LinkGram WS server on port ' + PORT);
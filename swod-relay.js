// SWOD 专属联机中继服务器（零依赖，纯 Node 内置模块，无需 npm install）
// 运行：node swod-relay.js   （端口可用环境变量 SWOD_RELAY_PORT 改，默认 8082）
//
// 与 swod-server.js（局域网版）的区别：
//   - 本服务器服务于「全局联机」模式，按房间号转发 JSON 消息，并维护公开房间列表（lobby）。
//   - 协议与游戏内全局联机的 t: 消息形状完全一致，游戏只需把传输层从公共 MQTT 换成它即可。
//
// 客户端 → 服务器消息（JSON）：
//   {type:"hello", room, name, pw, roomName, isHost, emoji, color, x, y, dir}  加入房间
//   {type:"lobby_sub"}                                                    订阅公开房间列表
//   {type:"lobby_announce", name, locked}                                  （可选）更新本房间展示名/是否上锁
//   {type:"ping"}                                                         心跳
//   {t:"state"|"chat"|"action"|"tile"|"char"|"mapfull"|"leave"|...}       房间内广播（服务器转发给同房间其他人）
// 服务器 → 客户端消息：
//   {type:"welcome", id, peers:[...]}     加入成功，返回你的 id 与当前房间内其他人
//   {type:"error", code, msg}             错误（如密码错误）
//   {type:"lobby_list", rooms:[{room,name,locked,count,ts}]}   公开房间列表（订阅后推送）
//   {type:"pong"}                         心跳回应
//   以及来自其他玩家的 t: 广播消息（不会回传发送者本人）

const http = require('http');
const crypto = require('crypto');

// 端口：部署平台（Render/Railway/Heroku/CloudBase 等）用 PORT 环境变量；本地用 SWOD_RELAY_PORT 或默认 8082
const PORT = parseInt(process.env.PORT || process.env.SWOD_RELAY_PORT || '8082', 10);
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

// roomCode -> { clients:Map<id, client>, name, locked, pw }
const rooms = {};
// 订阅了 lobby 列表的客户端集合
const lobbySubs = new Set();

function normalizeRoom(r) {
  return (r || 'LOBBY').toString().toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 24) || 'LOBBY';
}
function hashStr(s) {
  s = '' + (s || '');
  let h = 0;
  for (let i = 0; i < s.length; i++) { h = ((h << 5) - h) + s.charCodeAt(i); h |= 0; }
  return '' + h;
}

function sendFrame(socket, data, opcode) {
  opcode = opcode || 0x1;
  const payload = Buffer.isBuffer(data) ? data : Buffer.from(data, 'utf8');
  const len = payload.length;
  let header;
  if (len < 126) { header = Buffer.from([0x80 | opcode, len]); }
  else if (len < 65536) { header = Buffer.alloc(4); header[0] = 0x80 | opcode; header[1] = 126; header.writeUInt16BE(len, 2); }
  else { header = Buffer.alloc(10); header[0] = 0x80 | opcode; header[1] = 127; header.writeBigUInt64BE(BigInt(len), 2); }
  try { socket.write(Buffer.concat([header, payload])); } catch (e) {}
}

function landingHtml() {
  return '<!doctype html><html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>SWOD 中继服务器</title>'
    + '<style>body{margin:0;background:#0c1014;color:#dfe6ee;font-family:system-ui,"Segoe UI",sans-serif;display:flex;justify-content:center;padding:40px 16px;box-sizing:border-box;}'
    + '.card{max-width:520px;width:100%;background:#14181f;border:1px solid rgba(255,255,255,.12);border-radius:16px;padding:24px;line-height:1.7;}'
    + 'h1{font-size:20px;margin:0 0 6px;color:#7fb0ff;}code{background:#0c1014;padding:2px 6px;border-radius:5px;color:#9fd1a0;font-family:Consolas,monospace;}'
    + '.muted{color:#9aa;font-size:13px;}</style></head><body><div class="card">'
    + '<h1>🌐 SWOD 中继服务器</h1><div class="muted">端口 ' + PORT + ' · 零依赖 Node 服务器 · 服务于「全局联机」</div>'
    + '<p>这是 <b>Stay With Our Dates</b> 的专属联机中继。游戏内选「🌐 全局联机」并填本服务器地址（<code>ws://&lt;本机IP&gt;:' + PORT + '</code> 或部署后的 <code>wss://</code> 域名）即可稳定联机。</p>'
    + '<p class="muted">部署建议：放到一台国内/就近的服务器或支持 WebSocket 的静态托管上，前端用 <code>?relay=wss://你的地址</code> 或面板输入框指向它。</p>'
    + '</div></body></html>';
}

const server = http.createServer(function (req, res) {
  const url = (req.url || '/').split('?')[0];
  if (url === '/ping') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: true, port: PORT, rooms: Object.keys(rooms).length, t: Date.now() }));
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(landingHtml());
});

// ── 零依赖 WebSocket 握手 + 帧解析（与 swod-server.js 相同） ──
server.on('upgrade', function (req, socket) {
  const key = req.headers['sec-websocket-key'];
  if (!key) { try { socket.destroy(); } catch (e) {} return; }
  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  const client = {
    id: null, room: null, name: null,
    peer: { x: 0, y: 0, dir: 'down', emoji: '🧑', color: '#ffb3c1' },
    socket: socket
  };
  client.send = function (obj) { sendFrame(socket, JSON.stringify(obj)); };
  let buf = Buffer.alloc(0);
  socket.on('data', function (chunk) {
    buf = Buffer.concat([buf, chunk]);
    while (true) {
      if (buf.length < 2) break;
      const opcode = buf[0] & 0x0f;
      const masked = (buf[1] & 0x80) !== 0;
      let len = buf[1] & 0x7f; let offset = 2;
      if (len === 126) { if (buf.length < 4) break; len = buf.readUInt16BE(2); offset = 4; }
      else if (len === 127) { if (buf.length < 10) break; len = Number(buf.readBigUInt64BE(2)); offset = 10; }
      let maskKey = null;
      if (masked) { if (buf.length < offset + 4) break; maskKey = buf.slice(offset, offset + 4); offset += 4; }
      if (buf.length < offset + len) break;
      let payload = buf.slice(offset, offset + len);
      if (masked) { const o = Buffer.alloc(len); for (let i = 0; i < len; i++) o[i] = payload[i] ^ maskKey[i & 3]; payload = o; }
      buf = buf.slice(offset + len);
      if (opcode === 0x8) { try { socket.end(); } catch (e) {} return; }
      else if (opcode === 0x9) { sendFrame(socket, payload, 0xA); } // pong
      else if (opcode === 0x1) { onMessage(client, payload.toString('utf8')); }
    }
  });
  socket.on('close', function () { onClose(client); });
  socket.on('error', function () { onClose(client); });
});

function broadcastToRoom(room, obj, exceptId) {
  const r = rooms[room];
  if (!r) return;
  const s = JSON.stringify(obj);
  r.clients.forEach(function (c) {
    if (c.id !== exceptId && c.socket) sendFrame(c.socket, s);
  });
}

function pushLobby() {
  if (lobbySubs.size === 0) return;
  const list = [];
  Object.keys(rooms).forEach(function (code) {
    const r = rooms[code];
    if (r.clients.size > 0) list.push({ room: code, name: r.name || code, locked: !!r.locked, count: r.clients.size, ts: Date.now() });
  });
  const msg = JSON.stringify({ type: 'lobby_list', rooms: list });
  lobbySubs.forEach(function (c) { try { sendFrame(c.socket, msg); } catch (e) {} });
}

function onMessage(client, raw) {
  let m; try { m = JSON.parse(raw); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;

  if (m.type === 'ping') { client.send({ type: 'pong' }); return; }

  if (m.type === 'lobby_sub') {
    lobbySubs.add(client);
    // 立即推送一次当前列表
    const list = [];
    Object.keys(rooms).forEach(function (code) {
      const r = rooms[code];
      if (r.clients.size > 0) list.push({ room: code, name: r.name || code, locked: !!r.locked, count: r.clients.size, ts: Date.now() });
    });
    client.send({ type: 'lobby_list', rooms: list });
    return;
  }

  if (m.type === 'hello') {
    const room = normalizeRoom(m.room);
    const name = (m.name || '游客').toString().slice(0, 16);
    const pw = (m.pw || '').toString();
    const id = 'g_' + Math.random().toString(36).slice(2, 14);
    // 房间不存在则创建
    if (!rooms[room]) {
      rooms[room] = { clients: new Map(), name: (m.roomName || name).toString().slice(0, 24), locked: !!pw, pw: hashStr(pw) };
    }
    const r = rooms[room];
    // 密码校验（房间已存在且设了密码时）
    if (r.pw && r.pw !== hashStr(pw)) {
      client.send({ type: 'error', code: 'bad_pw', msg: '房间密码错误' });
      try { client.socket.end(); } catch (e) {}
      return;
    }
    client.id = id; client.room = room; client.name = name;
    if (m.emoji) client.peer.emoji = ('' + m.emoji).slice(0, 8);
    if (m.color) client.peer.color = ('' + m.color).slice(0, 16);
    if (typeof m.x === 'number') client.peer.x = m.x;
    if (typeof m.y === 'number') client.peer.y = m.y;
    if (m.dir) client.peer.dir = '' + m.dir;
    r.clients.set(id, client);
    // 返回 welcome（含当前房间内其他人）
    const peers = [];
    r.clients.forEach(function (v, k) {
      if (k !== id) peers.push({ id: k, name: v.name, x: v.peer.x, y: v.peer.y, dir: v.peer.dir, emoji: v.peer.emoji, color: v.peer.color });
    });
    client.send({ type: 'welcome', id: id, room: room, peers: peers });
    pushLobby();
    return;
  }

  if (m.type === 'lobby_announce') {
    if (!client.room || !rooms[client.room]) return;
    if (m.name) rooms[client.room].name = ('' + m.name).slice(0, 24);
    if (typeof m.locked === 'boolean') rooms[client.room].locked = m.locked;
    pushLobby();
    return;
  }

  // 房间内广播：所有带 t: 的消息转发给同房间其他人（不回传发送者）
  if (m.t && client.room && rooms[client.room] && rooms[client.room].clients.has(client.id)) {
    // 同步更新服务器保存的 peer 状态（供后续 welcome 使用）
    if (m.t === 'state') {
      if (typeof m.x === 'number') client.peer.x = m.x;
      if (typeof m.y === 'number') client.peer.y = m.y;
      if (m.dir) client.peer.dir = '' + m.dir;
      if (m.emoji) client.peer.emoji = ('' + m.emoji).slice(0, 8);
      if (m.color) client.peer.color = ('' + m.color).slice(0, 16);
    }
    if (m.t === 'leave') {
      broadcastToRoom(client.room, { t: 'leave', id: client.id, ts: Date.now() }, client.id);
      return;
    }
    broadcastToRoom(client.room, m, client.id);
    return;
  }
}

function onClose(client) {
  if (client.room && rooms[client.room]) {
    const r = rooms[client.room];
    if (client.id) {
      r.clients.delete(client.id);
      broadcastToRoom(client.room, { t: 'leave', id: client.id, ts: Date.now() }, client.id);
    }
    if (r.clients.size === 0) delete rooms[client.room];
  }
  lobbySubs.delete(client);
  pushLobby();
}

// 服务端主动发 ping 帧，保持连接（对抗代理/负载均衡的空闲超时）
setInterval(function () {
  Object.keys(rooms).forEach(function (code) {
    rooms[code].clients.forEach(function (c) {
      try { sendFrame(c.socket, Buffer.alloc(0), 0x9); } catch (e) {}
    });
  });
}, 25000);

server.listen(PORT, function () {
  console.log('[SWOD-Relay] 专属联机中继已启动（零依赖版）：');
  console.log('  全局联机地址 -> ws://localhost:' + PORT + '  （部署后用 wss:// 域名）');
  console.log('  状态检查 -> http://localhost:' + PORT + '/ping');
  console.log('  按 Ctrl+C 停止。');
});

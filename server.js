/**
 * MiniCord+ Server (single file)
 * - Express health endpoint
 * - Socket.io realtime chat
 * - Rooms (text channels) + in-memory message history
 * - Typing indicator
 * - Member list per channel
 * - Reactions + edit/delete (validated by device token - demo only)
 * - Voice signaling for WebRTC mesh (P2P) for small groups
 *
 * NOTE: This is a demo server. For production:
 * - add auth (JWT), database, rate limits, moderation
 * - add TURN server for reliable voice behind NAT
 * - serve frontend or lock CORS
 */

const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

const PORT = process.env.PORT || 3000;

const app = express();
app.get("/", (req, res) => res.json({ ok: true, name: "MiniCord+ Server", time: new Date().toISOString() }));
app.get("/health", (req, res) => res.send("ok"));

const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

/** ---------- In-memory data ---------- */
const servers = [
  { id: "default", name: "MiniCord+", icon: "MC" }
];

// Channels belong to a server
const channels = {
  text: [
    { id: "general", serverId: "default", name: "general" },
    { id: "help", serverId: "default", name: "help" },
    { id: "memes", serverId: "default", name: "memes" }
  ],
  voice: [
    { id: "lounge", serverId: "default", name: "Lounge" },
    { id: "gaming", serverId: "default", name: "Gaming" }
  ]
};

// Messages by channelId (keep last N)
const HISTORY_LIMIT = 200;
const messagesByChannel = new Map(); // channelId -> [{...}]

// Presence and membership
const users = new Map(); // socketId -> { userId, token, username, voiceChannelId|null }
const typingByChannel = new Map(); // channelId -> Map(userId -> {username, ts})

function now(){ return Date.now(); }
function roomText(channelId){ return `text:${channelId}`; }
function roomVoice(channelId){ return `voice:${channelId}`; }
function getHistory(channelId){
  return messagesByChannel.get(channelId) || [];
}
function setHistory(channelId, arr){
  messagesByChannel.set(channelId, arr.slice(-HISTORY_LIMIT));
}
function publicUser(u){
  return { userId: u.userId, username: u.username };
}
function onlineCount(){
  return users.size;
}
function emitPresence(){
  io.emit("presence", { onlineCount: onlineCount() });
}

function channelMembers(channelId){
  const room = io.sockets.adapter.rooms.get(roomText(channelId));
  if (!room) return [];
  const ids = Array.from(room);
  return ids
    .map(id => users.get(id))
    .filter(Boolean)
    .map(publicUser);
}

function genId(){
  return "m_" + Math.random().toString(36).slice(2) + now().toString(36);
}

function withMyReactions(msg, userId){
  const my = [];
  if (msg.reactionUsers && userId && msg.reactionUsers[userId]) {
    for (const e of Object.keys(msg.reactionUsers[userId])) my.push(e);
  }
  return { ...msg, myReactions: my };
}

function broadcastTyping(channelId){
  const map = typingByChannel.get(channelId);
  const list = map ? Array.from(map.values())
    .filter(x => now() - x.ts < 1500)
    .map(x => x.username) : [];
  io.to(roomText(channelId)).emit("typing", { channelId, users: list.slice(0, 5) });
}

/** ---------- Socket.io ---------- */
io.on("connection", (socket) => {
  // bootstrap on connection
  socket.on("auth", (payload = {}) => {
    // This is NOT secure auth. It's just to keep "own messages" per device.
    const userId = String(payload.userId || "");
    const token = String(payload.token || "");
    const username = String(payload.username || "User").slice(0, 24) || "User";
    if (!userId || !token) return;

    users.set(socket.id, { userId, token, username, voiceChannelId: null });
    emitPresence();
  });

  socket.on("get-bootstrap", () => {
    socket.emit("bootstrap", {
      servers,
      channels,
      presence: { onlineCount: onlineCount() }
    });
  });

  socket.on("join-text", ({ channelId } = {}) => {
    channelId = String(channelId || "general");
    // join room
    socket.rooms.forEach((r) => {
      if (typeof r === "string" && r.startsWith("text:")) socket.leave(r);
    });
    socket.join(roomText(channelId));

    const u = users.get(socket.id);
    const hist = getHistory(channelId).map(m => withMyReactions(m, u?.userId));
    const members = channelMembers(channelId);
    socket.emit("text-history", { channelId, messages: hist, members });
    io.to(roomText(channelId)).emit("members", { channelId, members });

    // typing cleanup
    if (!typingByChannel.has(channelId)) typingByChannel.set(channelId, new Map());
    broadcastTyping(channelId);
  });

  socket.on("typing", ({ channelId, on } = {}) => {
    channelId = String(channelId || "");
    const u = users.get(socket.id);
    if (!u || !channelId) return;

    if (!typingByChannel.has(channelId)) typingByChannel.set(channelId, new Map());
    const map = typingByChannel.get(channelId);

    if (on) map.set(u.userId, { username: u.username, ts: now() });
    else map.delete(u.userId);

    broadcastTyping(channelId);
  });

  socket.on("send-message", ({ channelId, content, attachment } = {}) => {
    channelId = String(channelId || "");
    const u = users.get(socket.id);
    if (!u || !channelId) return;

    const msg = {
      id: genId(),
      ts: now(),
      userId: u.userId,
      username: u.username,
      content: String(content || "").slice(0, 2000),
      attachment: attachment && attachment.kind === "image" ? {
        kind: "image",
        dataUrl: String(attachment.dataUrl || "").slice(0, 550000) // safety cap
      } : null,
      reactions: {},                 // emoji -> count
      reactionUsers: {}              // userId -> {emoji:true}
    };

    const hist = getHistory(channelId);
    hist.push(msg);
    setHistory(channelId, hist);

    io.to(roomText(channelId)).emit("message", { channelId, message: withMyReactions(msg, u.userId) });
  });

  socket.on("edit-message", ({ channelId, messageId, content } = {}) => {
    channelId = String(channelId || "");
    messageId = String(messageId || "");
    const u = users.get(socket.id);
    if (!u || !channelId || !messageId) return;

    const hist = getHistory(channelId);
    const msg = hist.find(m => m.id === messageId);
    if (!msg) return;

    // validate "ownership" using userId match (token check can be extended)
    if (msg.userId !== u.userId) return;

    msg.content = String(content || "").slice(0, 2000);
    io.to(roomText(channelId)).emit("message-updated", { channelId, message: withMyReactions(msg, u.userId) });
  });

  socket.on("delete-message", ({ channelId, messageId } = {}) => {
    channelId = String(channelId || "");
    messageId = String(messageId || "");
    const u = users.get(socket.id);
    if (!u || !channelId || !messageId) return;

    const hist = getHistory(channelId);
    const idx = hist.findIndex(m => m.id === messageId);
    if (idx === -1) return;

    if (hist[idx].userId !== u.userId) return;

    hist.splice(idx, 1);
    setHistory(channelId, hist);
    io.to(roomText(channelId)).emit("message-deleted", { channelId, messageId });
  });

  socket.on("react-message", ({ channelId, messageId, emoji } = {}) => {
    channelId = String(channelId || "");
    messageId = String(messageId || "");
    emoji = String(emoji || "").slice(0, 6);
    const u = users.get(socket.id);
    if (!u || !channelId || !messageId || !emoji) return;

    const hist = getHistory(channelId);
    const msg = hist.find(m => m.id === messageId);
    if (!msg) return;

    if (!msg.reactionUsers[u.userId]) msg.reactionUsers[u.userId] = {};
    const has = !!msg.reactionUsers[u.userId][emoji];

    if (has) {
      delete msg.reactionUsers[u.userId][emoji];
      msg.reactions[emoji] = Math.max(0, (msg.reactions[emoji] || 1) - 1);
      if (msg.reactions[emoji] === 0) delete msg.reactions[emoji];
    } else {
      msg.reactionUsers[u.userId][emoji] = true;
      msg.reactions[emoji] = (msg.reactions[emoji] || 0) + 1;
    }

    io.to(roomText(channelId)).emit("message-updated", { channelId, message: withMyReactions(msg, u.userId) });
  });

  /** ---------- Voice rooms + WebRTC signaling ---------- */
  socket.on("join-voice", ({ channelId } = {}) => {
    channelId = String(channelId || "");
    const u = users.get(socket.id);
    if (!u || !channelId) return;

    // leave previous voice room
    if (u.voiceChannelId) {
      socket.leave(roomVoice(u.voiceChannelId));
      io.to(roomVoice(u.voiceChannelId)).emit("voice-left", { peerId: socket.id });
    }

    u.voiceChannelId = channelId;
    users.set(socket.id, u);

    // join room
    socket.join(roomVoice(channelId));

    // send existing peers (socket ids) to newcomer
    const room = io.sockets.adapter.rooms.get(roomVoice(channelId));
    const peerIds = room ? Array.from(room).filter(id => id !== socket.id) : [];
    socket.emit("voice-peers", { channelId, peers: peerIds });
  });

  socket.on("leave-voice", ({ channelId } = {}) => {
    channelId = String(channelId || "");
    const u = users.get(socket.id);
    if (!u) return;

    const leaveId = channelId || u.voiceChannelId;
    if (!leaveId) return;

    socket.leave(roomVoice(leaveId));
    io.to(roomVoice(leaveId)).emit("voice-left", { peerId: socket.id });

    u.voiceChannelId = null;
    users.set(socket.id, u);
  });

  socket.on("voice-offer", ({ to, sdp, channelId } = {}) => {
    if (!to || !sdp || !channelId) return;
    io.to(to).emit("voice-offer", { from: socket.id, sdp, channelId });
  });
  socket.on("voice-answer", ({ to, sdp, channelId } = {}) => {
    if (!to || !sdp || !channelId) return;
    io.to(to).emit("voice-answer", { from: socket.id, sdp, channelId });
  });
  socket.on("voice-ice", ({ to, candidate, channelId } = {}) => {
    if (!to || !candidate || !channelId) return;
    io.to(to).emit("voice-ice", { from: socket.id, candidate, channelId });
  });

  socket.on("disconnect", () => {
    const u = users.get(socket.id);
    users.delete(socket.id);
    emitPresence();

    // voice cleanup
    if (u?.voiceChannelId) {
      io.to(roomVoice(u.voiceChannelId)).emit("voice-left", { peerId: socket.id });
    }

    // update member lists for all joined text rooms
    socket.rooms.forEach((r) => {
      if (typeof r === "string" && r.startsWith("text:")) {
        const channelId = r.split(":")[1];
        const members = channelMembers(channelId);
        io.to(roomText(channelId)).emit("members", { channelId, members });
      }
    });
  });
});

server.listen(PORT, () => {
  const localUrl = `http://localhost:${PORT}`;
  // إذا كنت على استضافة مثل Render/Railway/VPS ضع رابطك العام هنا كمتغير بيئة PUBLIC_URL
  // مثال: PUBLIC_URL=https://xxxx.onrender.com
  const publicUrl = process.env.PUBLIC_URL || "";
  console.log(`MiniCord+ server listening on :${PORT}`);
  console.log(`Local URL:  ${localUrl}`);
  if (publicUrl) console.log(`Public URL: ${publicUrl}`);
  else console.log(`Public URL: (ضع PUBLIC_URL في المتغيرات لعرض رابط الاستضافة هنا)`);
});

const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const {
  default: makeWASocket,
  useMultiFileAuthState,
  DisconnectReason,
  fetchLatestBaileysVersion
} = require("@whiskeysockets/baileys");
const QRCode = require("qrcode");
const cors = require("cors");
const fs = require("fs");
const path = require("path");

const app = express();
app.use(cors());

app.get("/", (req, res) => {
  res.status(200).json({ ok: true, connected: isConnected });
});

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*", methods: ["GET", "POST"] }
});

const PORT = process.env.PORT || 3000;
const AUTH_DIR = process.env.AUTH_DIR || path.join(__dirname, "auth_session");

let sock = null;
let lastQr = null;
let isConnected = false;

const contactsStore = {};
const chatsStore = {};
const statusesStore = [];
const avatarCache = {};
let avatarQueueRunning = false;
const avatarQueue = [];

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function formatTime(ts) {
  if (!ts) return "";
  const date = new Date(Number(ts) * 1000);
  if (Number.isNaN(date.getTime())) return "";
  return date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
}

function resolveName(jid, pushName) {
  if (!jid) return "";
  if (contactsStore[jid]?.name) return contactsStore[jid].name;
  if (contactsStore[jid]?.notify) return contactsStore[jid].notify;
  if (chatsStore[jid]?.name) return chatsStore[jid].name;
  if (pushName) return pushName;
  const num = jid.split("@")[0];
  return /^\d+$/.test(num) ? `+${num}` : num;
}

function enqueueAvatarFetch(jid) {
  if (!jid || jid.endsWith("@broadcast") || jid in avatarCache) return;
  if (!avatarQueue.includes(jid)) avatarQueue.push(jid);
  if (!avatarQueueRunning) processAvatarQueue();
}

async function processAvatarQueue() {
  avatarQueueRunning = true;
  while (avatarQueue.length > 0 && isConnected && sock) {
    const jid = avatarQueue.shift();
    if (!jid || jid in avatarCache) continue;
    try {
      const url = await sock.profilePictureUrl(jid, "image");
      avatarCache[jid] = url || "";
      if (url) {
        if (chatsStore[jid]) {
          chatsStore[jid].avatarUrl = url;
          io.emit("chats_update", Object.values(chatsStore));
        }
        statusesStore.forEach((st) => {
          if (st.senderJid === jid) st.avatarUrl = url;
        });
        io.emit("statuses_update", statusesStore);
      }
    } catch (_) {
      avatarCache[jid] = "";
    }
    await sleep(350); // Ritmo prudente para evitar picos de consulta
  }
  avatarQueueRunning = false;
}

function extractText(msgObj) {
  if (!msgObj) return "";
  return (
    msgObj.conversation ||
    msgObj.extendedTextMessage?.text ||
    msgObj.imageMessage?.caption ||
    (msgObj.imageMessage ? "Foto" : "") ||
    (msgObj.videoMessage ? "Video" : "") ||
    (msgObj.audioMessage ? "Audio" : "") ||
    (msgObj.documentMessage ? "Documento" : "") ||
    (msgObj.stickerMessage ? "Sticker" : "") ||
    ""
  );
}

async function getAccountInfo() {
  if (!sock?.user) return null;
  const rawId = sock.user.id || "";
  const phone = rawId.split(":")[0].split("@")[0];
  let myAvatar = avatarCache[rawId] || "";
  if (!myAvatar && sock.user.id) {
    try {
      const cleanJid = `${phone}@s.whatsapp.net`;
      myAvatar = (await sock.profilePictureUrl(cleanJid, "image")) || "";
      avatarCache[rawId] = myAvatar;
    } catch (_) {}
  }
  return {
    id: rawId,
    phone,
    name: sock.user.name || "",
    avatarUrl: myAvatar
  };
}

async function emitSnapshot(target = io) {
  const account = await getAccountInfo();
  target.emit("snapshot", {
    chats: Object.values(chatsStore),
    statuses: statusesStore,
    account
  });
}

async function connectToWhatsApp() {
  try {
    const { state, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
    const { version } = await fetchLatestBaileysVersion();

    sock = makeWASocket({
      version,
      auth: state,
      printQRInTerminal: false,
      browser: ["Chrome (Linux)", "", ""],
      syncFullHistory: true,
      keepAliveIntervalMs: 25000
    });

    sock.ev.on("creds.update", saveCreds);

    sock.ev.on("connection.update", async (update) => {
      const { connection, lastDisconnect, qr } = update;

      if (qr) {
        lastQr = await QRCode.toDataURL(qr);
        isConnected = false;
        io.emit("qr", lastQr);
      }

      if (connection === "open") {
        lastQr = null;
        isConnected = true;
        const account = await getAccountInfo();
        io.emit("ready", { account });
        await emitSnapshot(io);
      }

      if (connection === "close") {
        isConnected = false;
        const statusCode = lastDisconnect?.error?.output?.statusCode;
        const shouldReconnect = statusCode !== DisconnectReason.loggedOut;

        if (shouldReconnect) {
          setTimeout(connectToWhatsApp, 4000);
        } else {
          fs.rmSync(AUTH_DIR, { recursive: true, force: true });
          lastQr = null;
          connectToWhatsApp();
        }
      }
    });

    sock.ev.on("contacts.upsert", (contacts) => {
      for (const c of contacts) {
        if (!c.id) continue;
        contactsStore[c.id] = {
          jid: c.id,
          name: c.name || c.notify || "",
          notify: c.notify || ""
        };
        if (chatsStore[c.id] && (c.name || c.notify)) {
          chatsStore[c.id].name = c.name || c.notify;
        }
        enqueueAvatarFetch(c.id);
      }
      io.emit("chats_update", Object.values(chatsStore));
    });

    sock.ev.on("chats.upsert", (chats) => {
      for (const ch of chats) {
        if (!ch.id || ch.id === "status@broadcast") continue;
        enqueueAvatarFetch(ch.id);
        chatsStore[ch.id] = {
          jid: ch.id,
          name: ch.name || resolveName(ch.id, ""),
          avatarUrl: avatarCache[ch.id] || chatsStore[ch.id]?.avatarUrl || "",
          lastTime: ch.conversationTimestamp ? formatTime(ch.conversationTimestamp) : "",
          lastMessage: chatsStore[ch.id]?.lastMessage || "",
          lastFromMe: chatsStore[ch.id]?.lastFromMe || false,
          unreadCount: ch.unreadCount || 0,
          archived: Boolean(ch.archived),
          messages: chatsStore[ch.id]?.messages || []
        };
      }
      io.emit("chats_update", Object.values(chatsStore));
    });

    sock.ev.on("messaging-history.set", async ({ chats = [], contacts = [], messages = [] }) => {
      for (const c of contacts) {
        if (!c.id) continue;
        contactsStore[c.id] = {
          jid: c.id,
          name: c.name || c.notify || "",
          notify: c.notify || ""
        };
      }

      for (const ch of chats) {
        if (!ch.id || ch.id === "status@broadcast") continue;
        enqueueAvatarFetch(ch.id);
        chatsStore[ch.id] = {
          jid: ch.id,
          name: ch.name || resolveName(ch.id, ""),
          avatarUrl: avatarCache[ch.id] || "",
          lastTime: ch.conversationTimestamp ? formatTime(ch.conversationTimestamp) : "",
          lastMessage: chatsStore[ch.id]?.lastMessage || "",
          lastFromMe: chatsStore[ch.id]?.lastFromMe || false,
          unreadCount: ch.unreadCount || 0,
          archived: Boolean(ch.archived),
          messages: chatsStore[ch.id]?.messages || []
        };
      }

      for (const m of messages) {
        if (!m.message || !m.key?.remoteJid) continue;
        const jid = m.key.remoteJid;
        if (jid === "status@broadcast") continue;

        const text = extractText(m.message);
        const time = formatTime(m.messageTimestamp);
        const name = resolveName(jid, m.pushName);

        if (!chatsStore[jid]) {
          chatsStore[jid] = {
            jid,
            name,
            avatarUrl: avatarCache[jid] || "",
            lastTime: time,
            lastMessage: text,
            lastFromMe: Boolean(m.key.fromMe),
            unreadCount: 0,
            archived: false,
            messages: []
          };
        }
        if (name) chatsStore[jid].name = name;
        chatsStore[jid].messages.push({
          text,
          fromMe: Boolean(m.key.fromMe),
          timestamp: time,
          ts: Number(m.messageTimestamp || 0)
        });
        chatsStore[jid].lastMessage = text;
        chatsStore[jid].lastFromMe = Boolean(m.key.fromMe);
        chatsStore[jid].lastTime = time;
      }

      for (const id of Object.keys(chatsStore)) {
        chatsStore[id].messages.sort((a, b) => a.ts - b.ts);
      }

      await emitSnapshot(io);
    });

    sock.ev.on("messages.upsert", ({ messages }) => {
      for (const m of messages) {
        if (!m.message || !m.key?.remoteJid) continue;
        const jid = m.key.remoteJid;
        const text = extractText(m.message);
        const time = formatTime(m.messageTimestamp);

        if (jid === "status@broadcast") {
          const senderJid = m.key.participant || "";
          if (!senderJid) continue;
          enqueueAvatarFetch(senderJid);
          const senderName = resolveName(senderJid, m.pushName);
          statusesStore.unshift({
            id: m.key.id || `${senderJid}_${Date.now()}`,
            senderJid,
            senderName,
            avatarUrl: avatarCache[senderJid] || "",
            text,
            time
          });
          if (statusesStore.length > 50) statusesStore.pop();
          io.emit("statuses_update", statusesStore);
          continue;
        }

        enqueueAvatarFetch(jid);
        const name = resolveName(jid, m.pushName);
        if (!chatsStore[jid]) {
          chatsStore[jid] = {
            jid,
            name,
            avatarUrl: avatarCache[jid] || "",
            lastTime: time,
            lastMessage: text,
            lastFromMe: Boolean(m.key.fromMe),
            unreadCount: 0,
            archived: false,
            messages: []
          };
        }
        if (avatarCache[jid]) chatsStore[jid].avatarUrl = avatarCache[jid];
        if (!m.key.fromMe && m.pushName && !contactsStore[jid]?.name) {
          chatsStore[jid].name = m.pushName;
        }
        chatsStore[jid].lastMessage = text;
        chatsStore[jid].lastFromMe = Boolean(m.key.fromMe);
        chatsStore[jid].lastTime = time;
        chatsStore[jid].messages.push({
          text,
          fromMe: Boolean(m.key.fromMe),
          timestamp: time,
          ts: Number(m.messageTimestamp || Math.floor(Date.now() / 1000))
        });

        io.emit("message", {
          jid,
          name: chatsStore[jid].name,
          avatarUrl: chatsStore[jid].avatarUrl,
          text,
          fromMe: Boolean(m.key.fromMe),
          timestamp: time
        });
        io.emit("chats_update", Object.values(chatsStore));
      }
    });
  } catch (err) {
    console.error("Error en Baileys:", err);
    setTimeout(connectToWhatsApp, 5000);
  }
}

io.on("connection", async (socket) => {
  if (isConnected) {
    const account = await getAccountInfo();
    socket.emit("ready", { account });
    await emitSnapshot(socket);
  } else if (lastQr) {
    socket.emit("qr", lastQr);
  }

  socket.on("send_message", async ({ jid, text }) => {
    if (sock && isConnected && jid && text) {
      await sleep(250);
      await sock.sendMessage(jid, { text });
    }
  });

  socket.on("logout", async () => {
    try {
      if (sock) await sock.logout();
    } catch (e) {
      console.error("Error cerrando sesión:", e);
    }
  });
});

connectToWhatsApp();

server.listen(PORT, () => {
  console.log(`Servidor corriendo en puerto ${PORT}`);
});

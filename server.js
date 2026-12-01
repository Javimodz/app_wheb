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

function formatTime(ts) {
  const date = ts ? new Date(Number(ts) * 1000) : new Date();
  return date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
}

function resolveName(jid, pushName) {
  if (!jid) return "Desconocido";
  if (contactsStore[jid]?.name) return contactsStore[jid].name;
  if (contactsStore[jid]?.notify) return contactsStore[jid].notify;
  if (chatsStore[jid]?.name) return chatsStore[jid].name;
  if (pushName) return pushName;
  return jid.split("@")[0];
}

function extractText(msgObj) {
  if (!msgObj) return "";
  return (
    msgObj.conversation ||
    msgObj.extendedTextMessage?.text ||
    msgObj.imageMessage?.caption ||
    (msgObj.imageMessage ? "[Imagen]" : "") ||
    (msgObj.videoMessage ? "[Video]" : "") ||
    (msgObj.audioMessage ? "[Nota de voz / Audio]" : "") ||
    (msgObj.documentMessage ? "[Documento]" : "") ||
    "[Mensaje]"
  );
}

function getAccountInfo() {
  if (!sock?.user) return null;
  return {
    id: sock.user.id,
    phone: sock.user.id.split(":")[0].split("@")[0],
    name: sock.user.name || "Mi cuenta"
  };
}

function emitFullSnapshot(target = io) {
  target.emit("snapshot", {
    chats: Object.values(chatsStore),
    contacts: Object.values(contactsStore),
    statuses: statusesStore,
    account: getAccountInfo()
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
        io.emit("ready", { account: getAccountInfo() });
        emitFullSnapshot(io);
      }

      if (connection === "close") {
        isConnected = false;
        const statusCode = lastDisconnect?.error?.output?.statusCode;
        const shouldReconnect = statusCode !== DisconnectReason.loggedOut;

        if (shouldReconnect) {
          setTimeout(connectToWhatsApp, 3000);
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
          name: c.name || c.notify || c.id.split("@")[0],
          notify: c.notify || "",
          phone: c.id.split("@")[0]
        };
        if (chatsStore[c.id] && (c.name || c.notify)) {
          chatsStore[c.id].name = c.name || c.notify;
        }
      }
      io.emit("contacts_update", Object.values(contactsStore));
      io.emit("chats_update", Object.values(chatsStore));
    });

    sock.ev.on("chats.upsert", (chats) => {
      for (const ch of chats) {
        if (!ch.id || ch.id === "status@broadcast") continue;
        chatsStore[ch.id] = {
          jid: ch.id,
          name: ch.name || resolveName(ch.id, ""),
          lastTime: ch.conversationTimestamp ? formatTime(ch.conversationTimestamp) : "",
          lastMessage: chatsStore[ch.id]?.lastMessage || "",
          messages: chatsStore[ch.id]?.messages || []
        };
      }
      io.emit("chats_update", Object.values(chatsStore));
    });

    sock.ev.on("messaging-history.set", ({ chats = [], contacts = [], messages = [] }) => {
      for (const c of contacts) {
        if (!c.id) continue;
        contactsStore[c.id] = {
          jid: c.id,
          name: c.name || c.notify || c.id.split("@")[0],
          notify: c.notify || "",
          phone: c.id.split("@")[0]
        };
      }

      for (const ch of chats) {
        if (!ch.id || ch.id === "status@broadcast") continue;
        chatsStore[ch.id] = {
          jid: ch.id,
          name: ch.name || resolveName(ch.id, ""),
          lastTime: ch.conversationTimestamp ? formatTime(ch.conversationTimestamp) : "",
          lastMessage: chatsStore[ch.id]?.lastMessage || "",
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
          chatsStore[jid] = { jid, name, lastTime: time, lastMessage: text, messages: [] };
        }
        chatsStore[jid].name = name;
        chatsStore[jid].messages.push({
          text,
          fromMe: Boolean(m.key.fromMe),
          timestamp: time,
          ts: Number(m.messageTimestamp || 0)
        });
        chatsStore[jid].lastMessage = text;
        chatsStore[jid].lastTime = time;
      }

      for (const id of Object.keys(chatsStore)) {
        chatsStore[id].messages.sort((a, b) => a.ts - b.ts);
      }

      emitFullSnapshot(io);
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
          const senderName = resolveName(senderJid, m.pushName);
          statusesStore.unshift({
            id: m.key.id || `${senderJid}_${Date.now()}`,
            senderJid,
            senderName,
            text: text || "[Estado multimedia]",
            time
          });
          if (statusesStore.length > 50) statusesStore.pop();
          io.emit("statuses_update", statusesStore);
          continue;
        }

        const name = resolveName(jid, m.pushName);
        if (!chatsStore[jid]) {
          chatsStore[jid] = { jid, name, lastTime: time, lastMessage: text, messages: [] };
        }
        if (!m.key.fromMe && m.pushName && !contactsStore[jid]?.name) {
          chatsStore[jid].name = m.pushName;
        }
        chatsStore[jid].lastMessage = text;
        chatsStore[jid].lastTime = time;
        chatsStore[jid].messages.push({
          text,
          fromMe: Boolean(m.key.fromMe),
          timestamp: time,
          ts: Number(m.messageTimestamp || Date.now() / 1000)
        });

        io.emit("message", {
          jid,
          name: chatsStore[jid].name,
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

io.on("connection", (socket) => {
  if (isConnected) {
    socket.emit("ready", { account: getAccountInfo() });
    emitFullSnapshot(socket);
  } else if (lastQr) {
    socket.emit("qr", lastQr);
  }

  socket.on("send_message", async ({ jid, text }) => {
    if (sock && isConnected && jid && text) {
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
                                      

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
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

const PORT = process.env.PORT || 3000;
const AUTH_DIR = process.env.AUTH_DIR || path.join(__dirname, "auth_session");

let sock = null;
let lastQr = null;
let isConnected = false;

async function connectToWhatsApp() {
  try {
    const { state, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
    const { version } = await fetchLatestBaileysVersion();

    sock = makeWASocket({
      version,
      auth: state,
      printQRInTerminal: false,
      browser: ["Chrome (Linux)", "", ""],
      syncFullHistory: false,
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
        io.emit("ready");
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

    sock.ev.on("messages.upsert", ({ messages }) => {
      for (const m of messages) {
        if (!m.message) continue;
        const text =
          m.message.conversation ||
          m.message.extendedTextMessage?.text ||
          "[Mensaje multimedia]";
        const timestamp = new Date().toLocaleTimeString([], {
          hour: "2-digit",
          minute: "2-digit"
        });

        io.emit("message", {
          jid: m.key.remoteJid,
          name: m.pushName,
          text,
          fromMe: Boolean(m.key.fromMe),
          timestamp
        });
      }
    });
  } catch (err) {
    console.error("Error iniciando WhatsApp:", err);
    setTimeout(connectToWhatsApp, 5000);
  }
}

io.on("connection", (socket) => {
  if (isConnected) {
    socket.emit("ready");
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
      if (sock) {
        await sock.logout();
      }
    } catch (e) {
      console.error("Error al cerrar sesión:", e);
    }
  });
});

connectToWhatsApp();

server.listen(PORT, () => {
  console.log(`Servidor corriendo en puerto ${PORT}`);
});
  

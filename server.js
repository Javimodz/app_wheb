const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');
const fs = require('fs');
const pino = require('pino');
const {
  default: makeWASocket,
  useMultiFileAuthState,
  DisconnectReason,
  fetchLatestBaileysVersion
} = require('@whiskeysockets/baileys');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*' }
});

app.use(express.static(path.join(__dirname, 'public')));

const AUTH_DIR = process.env.AUTH_DIR || path.join(__dirname, 'auth_info');
if (!fs.existsSync(AUTH_DIR)) {
  fs.mkdirSync(AUTH_DIR, { recursive: true });
}

let sock = null;
let isStarting = false;
let isConnected = false;
const chatsStore = new Map();
const messagesStore = new Map();

function getSortedChats() {
  return Array.from(chatsStore.values()).sort((a, b) => (b.ts || 0) - (a.ts || 0));
}

function extractText(msg) {
  const m = msg?.message;
  if (!m) return '';
  return (
    m.conversation ||
    m.extendedTextMessage?.text ||
    m.imageMessage?.caption ||
    m.videoMessage?.caption ||
    (m.imageMessage ? '[Imagen]' : '') ||
    (m.videoMessage ? '[Video]' : '') ||
    (m.audioMessage ? '[Audio]' : '') ||
    (m.documentMessage ? '[Documento]' : '') ||
    '[Mensaje]'
  );
}

function saveMessage(chatId, rawMsg) {
  if (!chatId || chatId === 'status@broadcast') return null;
  const text = extractText(rawMsg);
  if (!text) return null;

  const fromMe = Boolean(rawMsg.key?.fromMe);
  const id = rawMsg.key?.id || `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
  const ts = Number(rawMsg.messageTimestamp || Math.floor(Date.now() / 1000));

  const list = messagesStore.get(chatId) || [];
  if (list.some((item) => item.id === id)) return null;

  const formatted = { id, chatId, fromMe, text, ts };
  list.push(formatted);
  list.sort((a, b) => a.ts - b.ts);
  messagesStore.set(chatId, list.slice(-100));

  const prev = chatsStore.get(chatId) || {
    id: chatId,
    name: rawMsg.pushName || chatId.split('@')[0],
    lastMessage: text,
    ts
  };

  chatsStore.set(chatId, {
    ...prev,
    name: !fromMe && rawMsg.pushName ? rawMsg.pushName : prev.name,
    lastMessage: text,
    ts: Math.max(prev.ts || 0, ts)
  });

  return formatted;
}

async function startWhatsApp(forceNew = false) {
  if (isStarting) return sock;
  isStarting = true;

  try {
    if (forceNew && sock) {
      try {
        sock.ev.removeAllListeners();
        sock.end(undefined);
      } catch (_) {}
      sock = null;
    }

    const { state, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
    let version;
    try {
      const latest = await fetchLatestBaileysVersion();
      version = latest.version;
    } catch (_) {
      version = undefined;
    }

    const socketConfig = {
      logger: pino({ level: 'silent' }),
      auth: state,
      printQRInTerminal: false,
      browser: ['Ubuntu', 'Chrome', '22.04.4']
    };
    if (version) socketConfig.version = version;

    sock = makeWASocket(socketConfig);

    sock.ev.on('creds.update', saveCreds);

    sock.ev.on('connection.update', (update) => {
      const { connection, lastDisconnect } = update;

      if (connection === 'open') {
        isConnected = true;
        console.log('WhatsApp conectado correctamente');
        io.emit('wa-status', { connected: true });
        io.emit('chats-update', getSortedChats());
      }

      if (connection === 'close') {
        isConnected = false;
        const statusCode = lastDisconnect?.error?.output?.statusCode;
        const loggedOut = statusCode === DisconnectReason.loggedOut;
        console.log('Conexion cerrada. Codigo:', statusCode, 'LoggedOut:', loggedOut);
        io.emit('wa-status', { connected: false, loggedOut });

        if (loggedOut) {
          fs.rmSync(AUTH_DIR, { recursive: true, force: true });
          fs.mkdirSync(AUTH_DIR, { recursive: true });
        }

        isStarting = false;
        setTimeout(() => {
          startWhatsApp(false);
        }, 2500);
        return;
      }
    });

    sock.ev.on('messaging-history.set', ({ chats = [], messages = [] }) => {
      for (const c of chats) {
        if (!c.id || c.id === 'status@broadcast') continue;
        const existing = chatsStore.get(c.id) || {};
        chatsStore.set(c.id, {
          id: c.id,
          name: c.name || c.subject || existing.name || c.id.split('@')[0],
          lastMessage: existing.lastMessage || '',
          ts: existing.ts || Number(c.conversationTimestamp || 0)
        });
      }

      for (const m of messages) {
        const chatId = m.key?.remoteJid;
        if (chatId) saveMessage(chatId, m);
      }

      io.emit('chats-update', getSortedChats());
    });

    sock.ev.on('chats.upsert', (chats = []) => {
      for (const c of chats) {
        if (!c.id || c.id === 'status@broadcast') continue;
        const existing = chatsStore.get(c.id) || {};
        chatsStore.set(c.id, {
          id: c.id,
          name: c.name || c.subject || existing.name || c.id.split('@')[0],
          lastMessage: existing.lastMessage || '',
          ts: existing.ts || Number(c.conversationTimestamp || 0)
        });
      }
      io.emit('chats-update', getSortedChats());
    });

    sock.ev.on('messages.upsert', ({ messages = [] }) => {
      let updated = false;
      for (const m of messages) {
        const chatId = m.key?.remoteJid;
        const saved = saveMessage(chatId, m);
        if (saved) {
          updated = true;
          io.emit('new-message', saved);
        }
      }
      if (updated) {
        io.emit('chats-update', getSortedChats());
      }
    });

    isStarting = false;
    return sock;
  } catch (err) {
    isStarting = false;
    console.error('Error iniciando Baileys:', err.message);
    throw err;
  }
}

io.on('connection', (socket) => {
  socket.emit('wa-status', { connected: isConnected });
  socket.emit('chats-update', getSortedChats());

  socket.on('request-pairing-code', async (rawPhone) => {
    try {
      const phone = String(rawPhone || '').replace(/\D/g, '');
      if (!phone || phone.length < 8) {
        return socket.emit('pairing-error', 'Ingresa un numero valido con codigo de pais (ej: 595981123456).');
      }

      if (!sock) {
        await startWhatsApp(false);
      }

      let retries = 0;
      while ((!sock || typeof sock.requestPairingCode !== 'function') && retries < 15) {
        await new Promise((r) => setTimeout(r, 400));
        retries++;
      }

      if (!sock || typeof sock.requestPairingCode !== 'function') {
        await startWhatsApp(true);
        await new Promise((r) => setTimeout(r, 1200));
      }

      const code = await sock.requestPairingCode(phone);
      const formattedCode = code.match(/.{1,4}/g)?.join('-') || code;
      socket.emit('pairing-code', formattedCode);
    } catch (err) {
      console.error('Error generando codigo:', err);
      socket.emit('pairing-error', 'No se pudo generar el codigo: ' + err.message);
    }
  });

  socket.on('get-messages', (chatId) => {
    socket.emit('chat-messages', {
      chatId,
      messages: messagesStore.get(chatId) || []
    });
  });

  socket.on('send-message', async ({ chatId, text }) => {
    try {
      if (!sock || !isConnected || !chatId || !text) return;
      const sent = await sock.sendMessage(chatId, { text });
      if (sent) {
        const saved = saveMessage(chatId, sent);
        if (saved) {
          io.emit('new-message', saved);
          io.emit('chats-update', getSortedChats());
        }
      }
    } catch (err) {
      socket.emit('send-error', 'Error al enviar mensaje: ' + err.message);
    }
  });
});

app.get('/health', (_req, res) => {
  res.json({
    ok: true,
    connected: isConnected,
    chatsCount: chatsStore.size
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => {
  console.log('Servidor listo en puerto', PORT);
  startWhatsApp(false).catch(() => {});
});

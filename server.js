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

const publicDir = path.join(__dirname, 'public');
const authDir = process.env.AUTH_DIR || path.join(__dirname, 'auth_info');

function ensureDir(dir) {
  if (!fs.existsSync(dir)) {
    fs.mkdirSync(dir, { recursive: true });
  }
}

function resetAuthDir() {
  fs.rmSync(authDir, { recursive: true, force: true });
  ensureDir(authDir);
}

ensureDir(publicDir);
ensureDir(authDir);

app.use(express.json({ limit: '1mb' }));
app.use(express.static(publicDir));

let sock = null;
let starting = false;
let pairingBusy = false;
let connected = false;
let reconnectTimer = null;
const chatsMap = new Map();
const msgsMap = new Map();

function clearSessionStore() {
  chatsMap.clear();
  msgsMap.clear();
}

function sortedChats() {
  return Array.from(chatsMap.values()).sort((a, b) => (b.ts || 0) - (a.ts || 0));
}

function normalizeTimestamp(rawTs) {
  if (!rawTs) return Math.floor(Date.now() / 1000);
  if (typeof rawTs === 'object' && rawTs !== null && 'low' in rawTs) {
    return Number(rawTs.low) || Math.floor(Date.now() / 1000);
  }
  const num = Number(rawTs);
  return Number.isFinite(num) && num > 0 ? num : Math.floor(Date.now() / 1000);
}

function textFromMsg(m) {
  const msg = m && m.message;
  if (!msg) return '';
  const unwrapped =
    msg.ephemeralMessage?.message ||
    msg.viewOnceMessage?.message ||
    msg.viewOnceMessageV2?.message ||
    msg;

  return (
    unwrapped.conversation ||
    unwrapped.extendedTextMessage?.text ||
    (unwrapped.imageMessage && (unwrapped.imageMessage.caption || '[Imagen]')) ||
    (unwrapped.videoMessage && (unwrapped.videoMessage.caption || '[Video]')) ||
    (unwrapped.audioMessage && '[Audio]') ||
    (unwrapped.documentMessage &&
      (unwrapped.documentMessage.fileName ? `[Documento: ${unwrapped.documentMessage.fileName}]` : '[Documento]')) ||
    (unwrapped.stickerMessage && '[Sticker]') ||
    (unwrapped.locationMessage && '[Ubicacion]') ||
    (unwrapped.contactMessage && '[Contacto]') ||
    ''
  );
}

function isIgnoredChat(chatId) {
  return !chatId || chatId === 'status@broadcast' || chatId.endsWith('@newsletter');
}

function upsertChatMeta(chatId, patch = {}) {
  if (isIgnoredChat(chatId)) return;
  const prev = chatsMap.get(chatId) || {
    id: chatId,
    name: chatId.split('@')[0],
    lastMessage: '',
    ts: 0
  };

  chatsMap.set(chatId, {
    id: chatId,
    name: patch.name && patch.name.trim() ? patch.name.trim() : prev.name,
    lastMessage: patch.lastMessage !== undefined ? patch.lastMessage : prev.lastMessage,
    ts: Math.max(prev.ts || 0, patch.ts || 0)
  });
}

function recordMessage(chatId, raw) {
  if (isIgnoredChat(chatId) || !raw) return null;
  const text = textFromMsg(raw);
  if (!text) return null;

  const id = (raw.key && raw.key.id) || `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
  const fromMe = Boolean(raw.key && raw.key.fromMe);
  const ts = normalizeTimestamp(raw.messageTimestamp);

  const list = msgsMap.get(chatId) || [];
  if (list.some((x) => x.id === id)) return null;

  const entry = { id, chatId, fromMe, text, ts };
  list.push(entry);
  list.sort((a, b) => a.ts - b.ts);
  msgsMap.set(chatId, list.slice(-150));

  const prev = chatsMap.get(chatId);
  const pushName = !fromMe && raw.pushName ? String(raw.pushName).trim() : '';

  upsertChatMeta(chatId, {
    name: pushName || prev?.name || chatId.split('@')[0],
    lastMessage: text,
    ts
  });

  return entry;
}

async function getBaileysVersionSafe() {
  try {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 4000);
    const latest = await fetchLatestBaileysVersion({ signal: controller.signal });
    clearTimeout(timeout);
    return latest?.version;
  } catch (_) {
    return undefined;
  }
}

async function destroyCurrentSocket() {
  if (!sock) return;
  const current = sock;
  sock = null;
  try {
    current.ev.removeAllListeners();
    if (typeof current.end === 'function') {
      current.end(undefined);
    } else if (current.ws && typeof current.ws.close === 'function') {
      current.ws.close();
    }
  } catch (_) {}
}

async function initWA(resetAuth = false) {
  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }

  if (starting) {
    while (starting) {
      await new Promise((r) => setTimeout(r, 150));
    }
    if (!resetAuth && sock) return sock;
  }

  starting = true;
  try {
    if (resetAuth) {
      resetAuthDir();
      clearSessionStore();
    }

    await destroyCurrentSocket();

    const { state, saveCreds } = await useMultiFileAuthState(authDir);
    const version = await getBaileysVersionSafe();

    const opts = {
      logger: pino({ level: 'silent' }),
      auth: state,
      printQRInTerminal: false,
      browser: ['Chrome', 'Linux', '124.0.0'],
      syncFullHistory: false,
      markOnlineOnConnect: false
    };
    if (version) opts.version = version;

    const newSock = makeWASocket(opts);
    sock = newSock;

    newSock.ev.on('creds.update', saveCreds);

    newSock.ev.on('connection.update', (update) => {
      if (newSock !== sock) return;

      if (update.connection === 'open') {
        connected = true;
        io.emit('wa-status', { connected: true, loggedOut: false });
        io.emit('chats-update', sortedChats());
      }

      if (update.connection === 'close') {
        connected = false;
        const statusCode =
          update.lastDisconnect?.error?.output?.statusCode ||
          update.lastDisconnect?.error?.data?.statusCode ||
          null;
        const isLoggedOut = statusCode === DisconnectReason.loggedOut;

        io.emit('wa-status', { connected: false, loggedOut: isLoggedOut });

        if (isLoggedOut) {
          resetAuthDir();
          clearSessionStore();
          io.emit('chats-update', []);
        }

        if (!pairingBusy) {
          reconnectTimer = setTimeout(() => {
            initWA(false).catch((err) => {
              console.error('Error al reconectar WhatsApp:', err.message);
            });
          }, isLoggedOut ? 1200 : 2500);
        }
      }
    });

    newSock.ev.on('messaging-history.set', ({ chats = [], messages = [] }) => {
      if (newSock !== sock) return;
      for (const c of chats) {
        if (!c?.id || isIgnoredChat(c.id)) continue;
        upsertChatMeta(c.id, {
          name: c.name || c.subject,
          ts: normalizeTimestamp(c.conversationTimestamp)
        });
      }
      for (const m of messages) {
        const chatId = m?.key?.remoteJid;
        if (chatId) recordMessage(chatId, m);
      }
      io.emit('chats-update', sortedChats());
    });

    newSock.ev.on('chats.upsert', (chats = []) => {
      if (newSock !== sock) return;
      for (const c of chats) {
        if (!c?.id || isIgnoredChat(c.id)) continue;
        upsertChatMeta(c.id, {
          name: c.name || c.subject,
          ts: normalizeTimestamp(c.conversationTimestamp)
        });
      }
      io.emit('chats-update', sortedChats());
    });

    newSock.ev.on('messages.upsert', ({ messages = [] }) => {
      if (newSock !== sock) return;
      let changed = false;
      for (const m of messages) {
        const chatId = m?.key?.remoteJid;
        const saved = recordMessage(chatId, m);
        if (saved) {
          changed = true;
          io.emit('new-message', saved);
        }
      }
      if (changed) {
        io.emit('chats-update', sortedChats());
      }
    });

    return newSock;
  } finally {
    starting = false;
  }
}

async function generatePairingCodeForPhone(phone) {
  if (pairingBusy) {
    throw new Error('Ya se esta generando un codigo, espera unos segundos.');
  }
  pairingBusy = true;

  try {
    if (!sock) {
      await initWA(false);
    }

    let attempts = 0;
    while ((!sock || typeof sock.requestPairingCode !== 'function') && attempts < 20) {
      await new Promise((r) => setTimeout(r, 300));
      attempts++;
    }

    if (!sock || typeof sock.requestPairingCode !== 'function') {
      await initWA(true);
      await new Promise((r) => setTimeout(r, 1000));
    }

    if (!sock || typeof sock.requestPairingCode !== 'function') {
      throw new Error('El socket de WhatsApp no esta listo para generar el codigo.');
    }

    const rawCode = await sock.requestPairingCode(phone);
    const clean = String(rawCode || '')
      .trim()
      .toUpperCase()
      .replace(/[^A-Z0-9]/g, '');

    if (!clean) {
      throw new Error('WhatsApp no devolvio un codigo valido.');
    }

    return clean.match(/.{1,4}/g)?.join('-') || clean;
  } finally {
    pairingBusy = false;
  }
}

app.get('/health', (req, res) => {
  res.status(200).json({ ok: true, connected, chatsCount: chatsMap.size });
});

app.get('*', (req, res) => {
  const indexPath = path.join(publicDir, 'index.html');
  if (fs.existsSync(indexPath)) {
    return res.sendFile(indexPath);
  }
  return res.status(200).send('Servidor activo. Falta public/index.html');
});

io.on('connection', (socket) => {
  socket.emit('wa-status', { connected, loggedOut: false });
  socket.emit('chats-update', sortedChats());

  socket.on('request-pairing-code', async (rawPhone) => {
    try {
      const phone = String(rawPhone || '').replace(/\D/g, '');
      if (!phone || phone.length < 8 || phone.length > 15) {
        return socket.emit('pairing-error', 'Numero invalido. Incluye codigo de pais.');
      }

      const formatted = await generatePairingCodeForPhone(phone);
      socket.emit('pairing-code', formatted);
    } catch (err) {
      socket.emit('pairing-error', err?.message || 'Error al solicitar el codigo de vinculacion.');
    }
  });

  socket.on('get-messages', (chatId) => {
    if (!chatId || typeof chatId !== 'string') return;
    socket.emit('chat-messages', {
      chatId,
      messages: msgsMap.get(chatId) || []
    });
  });

  socket.on('send-message', async ({ chatId, text }) => {
    try {
      const cleanText = String(text || '').trim();
      if (!sock || !connected) {
        return socket.emit('send-error', 'WhatsApp no esta conectado.');
      }
      if (!chatId || !cleanText) return;

      const sent = await sock.sendMessage(chatId, { text: cleanText });
      if (sent) {
        const saved = recordMessage(chatId, sent);
        if (saved) {
          io.emit('new-message', saved);
          io.emit('chats-update', sortedChats());
        }
      }
    } catch (err) {
      socket.emit('send-error', err?.message || 'No se pudo enviar el mensaje.');
    }
  });
});

function shutdown(signal) {
  console.log(`Recibida señal ${signal}, cerrando servidor...`);
  if (reconnectTimer) clearTimeout(reconnectTimer);
  destroyCurrentSocket().finally(() => {
    server.close(() => {
      process.exit(0);
    });
  });
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

const PORT = Number(process.env.PORT) || 3000;
server.listen(PORT, '0.0.0.0', () => {
  console.log(`Servidor escuchando en puerto ${PORT}`);
  initWA(false).catch((err) => {
    console.error('Error inicializando WhatsApp:', err.message);
  });
});

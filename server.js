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

app.use(express.static(__dirname));

const activeSockets = new Map();

function normalizePhoneToJid(phoneOrJid) {
    const raw = String(phoneOrJid || '').trim();
    if (!raw) return '';
    if (raw.includes('@s.whatsapp.net') || raw.includes('@g.us')) {
        return raw;
    }
    const digits = raw.replace(/\D/g, '');
    return digits ? `${digits}@s.whatsapp.net` : '';
}

function extractTextFromMessage(msg) {
    const m = msg?.message;
    if (!m) return '';
    return (
        m.conversation ||
        m.extendedTextMessage?.text ||
        m.imageMessage?.caption ||
        m.videoMessage?.caption ||
        (m.imageMessage ? '[Imagen]' : '') ||
        (m.audioMessage ? '[Audio]' : '') ||
        (m.videoMessage ? '[Video]' : '') ||
        (m.documentMessage ? '[Documento]' : '') ||
        ''
    );
}

async function startWhatsAppSession(username, targetSocketId = null) {
    const cleanUser = String(username || '').trim().toLowerCase();
    if (!cleanUser) return;

    const sessionFolder = path.join(__dirname, 'sessions', `session_${cleanUser}`);
    fs.mkdirSync(sessionFolder, { recursive: true });

    if (activeSockets.has(cleanUser)) {
        const existing = activeSockets.get(cleanUser);
        if (existing.isConnected) {
            io.to(cleanUser).emit('wa_connected', {
                username: cleanUser,
                phone: existing.phone || 'Vinculado'
            });
            return;
        }
        if (existing.lastQr && targetSocketId) {
            io.to(targetSocketId).emit('wa_qr', {
                username: cleanUser,
                qr: existing.lastQr
            });
            return;
        }
    }

    const { state, saveCreds } = await useMultiFileAuthState(sessionFolder);
    const { version } = await fetchLatestBaileysVersion();

    const sock = makeWASocket({
        version,
        logger: pino({ level: 'silent' }),
        auth: state,
        printQRInTerminal: false,
        browser: ['WhatsApp Web Portal', 'Chrome', '1.0.0']
    });

    const meta = { sock, isConnected: false, lastQr: null, phone: null };
    activeSockets.set(cleanUser, meta);

    sock.ev.on('creds.update', saveCreds);

    sock.ev.on('connection.update', async (update) => {
        const { connection, lastDisconnect, qr } = update;

        if (qr) {
            meta.lastQr = qr;
            meta.isConnected = false;
            io.to(cleanUser).emit('wa_qr', { username: cleanUser, qr });
        }

        if (connection === 'open') {
            meta.isConnected = true;
            meta.lastQr = null;
            const rawId = sock.user?.id || '';
            const phoneNumber = rawId.split(':')[0] || 'Vinculado';
            meta.phone = `+${phoneNumber}`;

            io.to(cleanUser).emit('wa_connected', {
                username: cleanUser,
                phone: meta.phone
            });
        }

        if (connection === 'close') {
            meta.isConnected = false;
            const statusCode = lastDisconnect?.error?.output?.statusCode;
            const shouldReconnect = statusCode !== DisconnectReason.loggedOut;

            if (statusCode === DisconnectReason.loggedOut) {
                fs.rmSync(sessionFolder, { recursive: true, force: true });
                activeSockets.delete(cleanUser);
                io.to(cleanUser).emit('wa_logged_out', { username: cleanUser });
            } else if (shouldReconnect) {
                activeSockets.delete(cleanUser);
                setTimeout(() => startWhatsAppSession(cleanUser), 1500);
            }
        }
    });

    sock.ev.on('messages.upsert', async ({ messages, type }) => {
        if (type !== 'notify' || !Array.isArray(messages)) return;

        for (const msg of messages) {
            if (!msg.message) continue;
            const jid = msg.key?.remoteJid || '';
            if (!jid || jid === 'status@broadcast') continue;

            const text = extractTextFromMessage(msg);
            if (!text) continue;

            const fromMe = Boolean(msg.key?.fromMe);
            const senderName = fromMe ? 'Tú' : (msg.pushName || jid.split('@')[0]);
            const timestamp = Number(msg.messageTimestamp || Math.floor(Date.now() / 1000)) * 1000;

            io.to(cleanUser).emit('wa_message', {
                username: cleanUser,
                jid,
                senderName,
                text,
                fromMe,
                timestamp
            });
        }
    });
}

async function logoutWhatsAppSession(username) {
    const cleanUser = String(username || '').trim().toLowerCase();
    const sessionFolder = path.join(__dirname, 'sessions', `session_${cleanUser}`);
    const existing = activeSockets.get(cleanUser);

    try {
        if (existing?.sock) {
            await existing.sock.logout();
        }
    } catch (_) {}

    activeSockets.delete(cleanUser);
    fs.rmSync(sessionFolder, { recursive: true, force: true });
    io.to(cleanUser).emit('wa_logged_out', { username: cleanUser });
}

io.on('connection', (socket) => {
    socket.on('join_client_room', ({ username }) => {
        if (!username) return;
        const cleanUser = username.trim().toLowerCase();
        socket.join(cleanUser);
        startWhatsAppSession(cleanUser, socket.id);
    });

    socket.on('request_new_qr', ({ username }) => {
        if (!username) return;
        const cleanUser = username.trim().toLowerCase();
        const existing = activeSockets.get(cleanUser);
        if (existing?.sock) {
            try { existing.sock.end(undefined); } catch (_) {}
            activeSockets.delete(cleanUser);
        }
        startWhatsAppSession(cleanUser, socket.id);
    });

    socket.on('logout_whatsapp', ({ username }) => {
        logoutWhatsAppSession(username);
    });

    socket.on('send_wa_message', async ({ username, to, text, tempId }) => {
        const cleanUser = String(username || '').trim().toLowerCase();
        const cleanText = String(text || '').trim();
        const jid = normalizePhoneToJid(to);

        if (!cleanUser || !jid || !cleanText) {
            socket.emit('wa_send_error', {
                tempId,
                error: 'Indica un número válido y un mensaje.'
            });
            return;
        }

        const session = activeSockets.get(cleanUser);
        if (!session || !session.isConnected || !session.sock) {
            socket.emit('wa_send_error', {
                tempId,
                error: 'El WhatsApp de este cliente no está conectado.'
            });
            return;
        }

        try {
            await session.sock.sendMessage(jid, { text: cleanText });
            const payload = {
                username: cleanUser,
                jid,
                senderName: 'Tú',
                text: cleanText,
                fromMe: true,
                timestamp: Date.now(),
                tempId
            };
            io.to(cleanUser).emit('wa_message', payload);
        } catch (err) {
            socket.emit('wa_send_error', {
                tempId,
                error: 'No se pudo enviar el mensaje por WhatsApp.'
            });
        }
    });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
    console.log(`Servidor corriendo en puerto ${PORT}`);
});

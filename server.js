const WebSocket = require('ws');
const http = require('http');
const { URL } = require('url');

const PORT = process.env.PORT || 8080;

// =====================
// PRESENCE (room -> Map)
// =====================
const presence = new Map();

function getRoomPresence(room) {
    if (!presence.has(room)) {
        presence.set(room, new Map());
    }
    return presence.get(room);
}

function sendToRoom(room, data) {
    const payload = JSON.stringify(data);
    wss.clients.forEach((client) => {
        if (
            client.readyState === WebSocket.OPEN &&
            client.room === room
        ) {
            client.send(payload);
        }
    });
}

function broadcastOnline(room) {
    const usersMap = presence.get(room);
    if (!usersMap) {
        sendToRoom(room, { type: 'online', room, count: 0, users: [], typing: [] });
        return;
    }
    const users = [];
    const typing = [];
    usersMap.forEach((user) => {
        users.push({ id: user.userId, fullName: user.fullName });
        if (user.typing) typing.push(user.fullName);
    });
    sendToRoom(room, { type: 'online', room, count: users.length, users, typing });
}

function removeClientFromPresence(ws) {
    const room = ws.room;
    if (!room) return;
    const usersMap = presence.get(room);
    if (!usersMap) return;
    const userId = ws.userId;
    if (userId !== null && userId !== undefined) {
        const key = String(userId);
        const user = usersMap.get(key);
        if (user && user.ws === ws) {
            usersMap.delete(key);
        }
    }
    if (usersMap.size === 0) presence.delete(room);
    broadcastOnline(room);
}

// =====================
// HTTP + WS сервер
// =====================
const server = http.createServer((req, res) => {
    // CORS
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

    if (req.method === 'OPTIONS') {
        res.writeHead(204);
        res.end();
        return;
    }

    // =====================
    // POST /broadcast — приём сообщений от PHP
    // =====================
    if (req.method === 'POST' && req.url === '/broadcast') {
        let body = '';
        req.on('data', chunk => { body += chunk.toString(); });
        req.on('end', () => {
            try {
                const data = JSON.parse(body);
                const room = data.room || 'global';

                console.log('[BROADCAST] room:', room, 'type:', data.type);

                // Рассылаем всем клиентам в комнате, КРОМЕ отправителя
                // (отправитель уже получил свой ответ через AJAX)
                wss.clients.forEach((client) => {
                    if (
                        client.readyState === WebSocket.OPEN &&
                        client.room === room &&
                        String(client.userId) !== String(data.message?.user_id)
                    ) {
                        client.send(JSON.stringify(data));
                    }
                });

                res.writeHead(200, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify({ success: true }));
            } catch (e) {
                console.error('[BROADCAST] Invalid JSON:', e.message);
                res.writeHead(400);
                res.end(JSON.stringify({ success: false, error: 'Invalid JSON' }));
            }
        });
        return;
    }

    // =====================
    // Health check (все остальные GET)
    // =====================
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('WebSocket server is running');
});

const wss = new WebSocket.Server({ server });

// =====================
// WebSocket-подключения
// =====================
wss.on('connection', (ws, req) => {
    const urlObj = new URL(req.url, `http://${req.headers.host}`);
    const room = urlObj.searchParams.get('room');

    ws.room = room || 'global';
    ws.userId = null;

    console.log('[WS] connected room:', ws.room);

    ws.send(JSON.stringify({ type: 'connected', room: ws.room }));

    ws.on('message', (data) => {
        let message;
        try {
            message = JSON.parse(data.toString());
        } catch (e) {
            console.error('[WS] invalid message:', data.toString());
            return;
        }

        console.log('[WS] type:', message.type, 'room:', ws.room);

        // PRESENCE
        if (message.type === 'presence') {
            if (message.user_id === undefined || message.user_id === null) return;
            ws.userId = message.user_id;
            const usersMap = getRoomPresence(ws.room);
            const key = String(message.user_id);
            const oldUser = usersMap.get(key);
            const fullName = message.fullName || message.full_name ||
                (oldUser ? oldUser.fullName : 'Пользователь ' + message.user_id);
            usersMap.set(key, {
                userId: message.user_id,
                fullName: fullName,
                typing: message.typing === true,
                ws: ws
            });
            broadcastOnline(ws.room);
            return;
        }

        // Все остальные сообщения — ретранслируем в комнату
        wss.clients.forEach((client) => {
            if (
                client !== ws &&
                client.readyState === WebSocket.OPEN &&
                client.room === ws.room
            ) {
                client.send(JSON.stringify(message));
            }
        });
    });

    ws.on('close', () => {
        console.log('[WS] disconnected room:', ws.room, 'user:', ws.userId);
        removeClientFromPresence(ws);
    });

    ws.on('error', (error) => {
        console.error('[WS] error:', error.message);
    });
});

// =====================
// Запуск
// =====================
server.listen(PORT, '0.0.0.0', () => {
    console.log(`WebSocket server running on port ${PORT}`);
});

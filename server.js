'use strict';
const http = require('node:http');
const crypto = require('node:crypto');
const WebSocket = require('ws');
const PORT = Number(process.env.PORT || 8080);
const AUTH = process.env.WS_AUTH_SECRET || '';
const BROADCAST = process.env.WS_BROADCAST_SECRET || '';
if (AUTH.length < 32 || BROADCAST.length < 32 || AUTH === BROADCAST) {
    throw new Error('Configure two distinct WebSocket secrets (at least 32 characters)');
}
const roomPattern = /^(project|group|user|private|call)_[1-9][0-9]*$/;
const MAX = 256 * 1024;
const now = () => Math.floor(Date.now() / 1000);
function equal(a, b) {
    const x = Buffer.from(a), y = Buffer.from(b);
    return x.length === y.length && crypto.timingSafeEqual(x, y);
}
// Token: base64url(JSON).base64url(HMAC-SHA256(encoded JSON)).
function verify(token, room) {
    if (!token || token.length > 4096 || !roomPattern.test(room || '')) throw Error('Unauthorized');
    const parts = token.split('.');
    if (parts.length !== 2 || parts.some(p => !/^[A-Za-z0-9_-]+$/.test(p))) throw Error('Unauthorized');
    const [payload, signature] = parts;
    const expected = crypto.createHmac('sha256', AUTH).update(payload).digest('base64url');
    if (!equal(signature, expected)) throw Error('Unauthorized');
    const claims = JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
    if (claims.aud !== 'crm-ws' || claims.room !== room || !Number.isSafeInteger(claims.uid) || claims.uid <= 0 || !Number.isSafeInteger(claims.exp) || claims.exp <= now() || claims.exp > now() + 300 || typeof claims.name !== 'string' || claims.name.length > 255) throw Error('Unauthorized');
    if (room.startsWith('user_') && room !== `user_${claims.uid}`) throw Error('Unauthorized');
    if (room.startsWith('call_') && (!['caller', 'receiver'].includes(claims.role) || !Number.isSafeInteger(claims.peer) || claims.peer <= 0 || claims.peer === claims.uid)) throw Error('Unauthorized');
    return claims;
}
function active(ws) { return ws.readyState === WebSocket.OPEN && ws.claims.exp > now(); }
function send(ws, data) {
    if (!active(ws)) return;
    if (ws.bufferedAmount > MAX * 4) return ws.terminate();
    ws.send(JSON.stringify(data));
}
function roomSend(room, data, filter = () => true) {
    for (const ws of wss.clients) if (ws.room === room && filter(ws)) send(ws, data);
}
function presence(room) {
    if (!/^(project|group)_/.test(room)) return;
    const users = new Map();
    for (const ws of wss.clients) {
        if (!active(ws) || ws.room !== room) continue;
        const { uid, name } = ws.claims;
        const old = users.get(uid);
        users.set(uid, { id: uid, fullName: name, typing: Boolean(old?.typing || ws.typingUntil > Date.now()) });
    }
    const list = [...users.values()];
    roomSend(room, { type: 'online', room, count: list.length, users: list.map(({id, fullName}) => ({id, fullName})), typing: list.filter(u => u.typing).map(u => u.fullName) });
	}
	const server = http.createServer(async (req, res) => {
		const reply = (status, data) => { res.writeHead(status, {'Content-Type':'application/json'}); res.end(JSON.stringify(data)); };
		if (req.method === 'GET' && ['/', '/health'].includes(req.url)) return reply(200, {success:true});
		if (req.method !== 'POST' || req.url !== '/broadcast') return reply(404, {success:false});
		if (!equal(req.headers.authorization || '', `Bearer ${BROADCAST}`)) return reply(401, {success:false});
	try {
		let size = 0; const chunks = [];
		for await (const chunk of req) {
			size += chunk.length;
			if (size > MAX) { req.destroy(); return; }
			chunks.push(chunk);
		}
		const data = JSON.parse(
			Buffer.concat(chunks).toString('utf8')
		);

		const allowedEvents = [
			'message',
			'private_message',
			'notification',
			'announcement',
			'incoming_call',
			'call_accepted',
			'call_rejected',
			'call_ended',
			'refresh'
		];

		if (
			!data ||
			typeof data !== 'object' ||
			!allowedEvents.includes(data.type)
		) {
			return reply(400, {success: false});
		}

		// Поддерживаем старый формат room
		// и новый пакетный формат rooms.
		const requestedRooms = Array.isArray(data.rooms)
			? data.rooms
			: [data.room];

		if (
			requestedRooms.length === 0 ||
			requestedRooms.length > 1000 ||
			requestedRooms.some(room =>
				typeof room !== 'string' ||
				!roomPattern.test(room)
			)
		) {
			return reply(400, {success: false});
		}

		// Исключаем повторяющиеся комнаты.
		const rooms = new Set(requestedRooms);

		let connections = 0;

		// Один проход по всем подключённым клиентам.
		for (const ws of wss.clients) {

			if (!active(ws) || !rooms.has(ws.room)) {
				continue;
			}

			send(ws, {
				type: 'refresh',
				room: ws.room,
				event: data.type
			});

			connections++;
		}

		return reply(200, {
			success: true,
			rooms: rooms.size,
			connections: connections
		});

    } catch { if (!res.headersSent && !res.destroyed) reply(400, {success:false}); }
});
server.requestTimeout = 15000;
const wss = new WebSocket.Server({noServer:true, maxPayload:MAX, perMessageDeflate:false});
server.on('upgrade', (req, socket, head) => {
    try {
        const url = new URL(req.url, 'http://localhost');
        const room = url.searchParams.get('room');
        const claims = verify(url.searchParams.get('token'), room);
        wss.handleUpgrade(req, socket, head, ws => { ws.room = room; ws.claims = claims; wss.emit('connection', ws); });
    } catch { socket.end('HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n'); }
});
wss.on('connection', ws => {
    ws.alive = true; ws.typingUntil = 0; ws.windowStart = Date.now(); ws.events = 0;
    ws.on('error', () => ws.terminate());
    ws.on('pong', () => { ws.alive = true; });
    send(ws, {type:'connected', room:ws.room});
    presence(ws.room);
    ws.on('message', (raw, binary) => {
        if (!active(ws)) return ws.close(4001, 'Token expired');
        if (Date.now() - ws.windowStart >= 10000) { ws.windowStart = Date.now(); ws.events = 0; }
        if (++ws.events > 150) return ws.close(1008, 'Rate limit');
        if (binary) return ws.close(1003, 'Text required');
        let data; try { data = JSON.parse(raw.toString()); } catch { return; }
        if (!data || typeof data !== 'object') return;
        if (data.type === 'presence' && /^(project|group)_/.test(ws.room)) {
            ws.typingUntil = data.typing === true ? Date.now() + 15000 : 0;
            presence(ws.room);
            return;
        }
        // Chat messages must be persisted by Yii2, never relayed from browsers.
        if (!ws.room.startsWith('call_') || !['offer','answer','ice','hangup'].includes(data.type)) return;
        if (data.type === 'offer' && ws.claims.role !== 'caller') return;
        if (data.type === 'answer' && ws.claims.role !== 'receiver') return;
        const callId = Number(ws.room.slice(5));
        const event = {type:data.type, call_id:callId, sender_id:ws.claims.uid, sender_role:ws.claims.role};
        if (['offer','answer'].includes(data.type)) event.sdp = data.sdp;
        if (data.type === 'ice') event.candidate = data.candidate;
        roomSend(ws.room, event, peer => peer.claims.uid === ws.claims.peer && peer.claims.peer === ws.claims.uid);
    });
    ws.on('close', () => presence(ws.room));
});
const timer = setInterval(() => {
    const rooms = new Set();
    for (const ws of wss.clients) {
        if (ws.claims.exp <= now()) {
			if (ws.readyState === WebSocket.OPEN) {
				ws.close(4001, 'Token expired');
			}
			continue;
		}
        if (ws.typingUntil && ws.typingUntil <= Date.now()) { ws.typingUntil = 0; rooms.add(ws.room); }
    }
    for (const room of rooms) presence(room);
}, 1000);
const heartbeat = setInterval(() => {
    for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); }
}, 30000);
server.on('close', () => { clearInterval(timer); clearInterval(heartbeat); });
server.listen(PORT, '0.0.0.0', () => console.log(`WebSocket server running on port ${PORT}`));

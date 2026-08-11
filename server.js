const WebSocket = require('ws');
const http = require('http');

const server = http.createServer();
const wss = new WebSocket.Server({ server });

const rooms = {};

wss.on('connection', (ws, req) => {
    const url = new URL(req.url, 'http://localhost');
    const roomId = url.searchParams.get('room') || 'default';

    if (!rooms[roomId]) rooms[roomId] = [];
    rooms[roomId].push(ws);

    console.log(`Client connected to room: ${roomId}`);

    ws.on('message', (data) => {
        rooms[roomId].forEach(client => {
            if (client !== ws && client.readyState === WebSocket.OPEN) {
                client.send(data.toString());
            }
        });
    });

    ws.on('close', () => {
        rooms[roomId] = rooms[roomId].filter(c => c !== ws);
    });
});

const PORT = process.env.PORT || 8080;
server.listen(PORT, () => console.log(`WS running on port ${PORT}`));

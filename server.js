const WebSocket = require('ws');
const http = require('http');
const { URL } = require('url');

const server = http.createServer((req, res) => {
    res.writeHead(200, {
        'Content-Type': 'text/plain; charset=utf-8'
    });

    res.end('WebSocket server is running');
});

const wss = new WebSocket.Server({ server });

wss.on('connection', (ws, req) => {

    const url = new URL(
        req.url,
        `http://${req.headers.host}`
    );

    const room = url.searchParams.get('room');

    ws.room = room || 'global';

    console.log(
        'Client connected:',
        'room =',
        ws.room
    );

    ws.send(JSON.stringify({
        type: 'connected',
        room: ws.room
    }));

    ws.on('message', (data) => {

        let message;

        try {
            message = JSON.parse(data.toString());
        } catch (e) {
            console.error('Invalid WS message:', data.toString());
            return;
        }

        console.log(
            'WS message:',
            message.type,
            'room:',
            ws.room
        );

        /*
         * Пересылаем только клиентам
         * из той же комнаты.
         */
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

        console.log(
            'Client disconnected:',
            'room =',
            ws.room
        );

    });

    ws.on('error', (error) => {

        console.error(
            'WebSocket client error:',
            error
        );

    });

});

const PORT = process.env.PORT || 8080;

server.listen(PORT, '0.0.0.0', () => {

    console.log(
        `WebSocket server is running on port ${PORT}`
    );

});
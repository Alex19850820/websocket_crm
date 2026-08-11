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

/**
 * Presence:
 *
 * room -> Map(userId -> {
 *     userId,
 *     fullName,
 *     typing,
 *     ws
 * })
 */
const presence = new Map();


/**
 * Получить список пользователей комнаты.
 */
function getRoomPresence(room) {

    if (!presence.has(room)) {
        presence.set(room, new Map());
    }

    return presence.get(room);
}


/**
 * Отправить событие всем клиентам комнаты.
 */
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


/**
 * Отправить всем клиентам комнаты
 * актуальное состояние online/typing.
 */
function broadcastOnline(room) {

    const usersMap = presence.get(room);

    if (!usersMap) {
        sendToRoom(room, {
            type: 'online',
            room: room,
            count: 0,
            users: [],
            typing: []
        });

        return;
    }

    const users = [];
    const typing = [];

    usersMap.forEach((user) => {

        users.push({
            id: user.userId,
            fullName: user.fullName
        });

        if (user.typing) {
            typing.push(user.fullName);
        }

    });

    sendToRoom(room, {
        type: 'online',
        room: room,
        count: users.length,
        users: users,
        typing: typing
    });
}


/**
 * Удалить пользователя из presence
 * при закрытии WebSocket-соединения.
 */
function removeClientFromPresence(ws) {

    const room = ws.room;

    if (!room) {
        return;
    }

    const usersMap = presence.get(room);

    if (!usersMap) {
        return;
    }

    const userId = ws.userId;

    if (userId !== null && userId !== undefined) {

        const key = String(userId);
        const user = usersMap.get(key);

        /*
         * Удаляем только это соединение.
         * Если у пользователя открыта другая
         * вкладка/сессия, она не будет удалена.
         */
        if (user && user.ws === ws) {
            usersMap.delete(key);
        }
    }

    if (usersMap.size === 0) {
        presence.delete(room);
    }

    broadcastOnline(room);
}


wss.on('connection', (ws, req) => {

    const url = new URL(
        req.url,
        `http://${req.headers.host}`
    );

    const room = url.searchParams.get('room');

    ws.room = room || 'global';
    ws.userId = null;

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

            message = JSON.parse(
                data.toString()
            );

        } catch (e) {

            console.error(
                'Invalid WS message:',
                data.toString()
            );

            return;
        }

        console.log(
            'WS message:',
            message.type,
            'room:',
            ws.room
        );


        /**
         * ==========================
         * PRESENCE
         * ==========================
         */

        if (message.type === 'presence') {

            if (
                message.user_id === undefined ||
                message.user_id === null
            ) {
                return;
            }

            ws.userId = message.user_id;

            const usersMap =
                getRoomPresence(ws.room);

            const key =
                String(message.user_id);

            const oldUser =
                usersMap.get(key);

            const fullName =
                message.fullName ||
                message.full_name ||
                (
                    oldUser
                        ? oldUser.fullName
                        : 'Пользователь ' + message.user_id
                );

            usersMap.set(key, {
                userId: message.user_id,
                fullName: fullName,
                typing: message.typing === true,
                ws: ws
            });

            broadcastOnline(ws.room);

            return;
        }


        /**
         * ==========================
         * ОСТАЛЬНЫЕ СОБЫТИЯ
         * ==========================
         *
         * message
         * message_read
         * incoming_call
         * call_accepted
         * call_rejected
         * call_ended
         * offer
         * answer
         * ice
         * hangup
         */

        wss.clients.forEach((client) => {

            if (
                client !== ws &&
                client.readyState === WebSocket.OPEN &&
                client.room === ws.room
            ) {

                client.send(
                    JSON.stringify(message)
                );
            }

        });

    });


    ws.on('close', () => {

        console.log(
            'Client disconnected:',
            'room =',
            ws.room,
            'user =',
            ws.userId
        );

        removeClientFromPresence(ws);
    });


    ws.on('error', (error) => {

        console.error(
            'WebSocket client error:',
            error
        );
    });

});


const PORT =
    process.env.PORT || 8080;


server.listen(
    PORT,
    '0.0.0.0',
    () => {

        console.log(
            `WebSocket server is running on port ${PORT}`
        );
    }
);
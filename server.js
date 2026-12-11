import express from 'express';
import { WebSocketServer, WebSocket } from 'ws';
import { TikTokLiveConnection } from 'tiktok-live-connector';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));

const app = express();
app.use(express.json());

app.use((_, res, next) => {
  res.header('Access-Control-Allow-Origin', '*');
  res.header('Access-Control-Allow-Headers', 'Content-Type');
  res.header('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
  if (_.method === 'OPTIONS') return res.sendStatus(204);
  next();
});

const port = Number(process.env.PORT || 8787);
const server = app.listen(port, () => {
  console.log(`TikTok LIVE bridge listening on http://localhost:${port}`);
});

const sockets = new WebSocketServer({ server, path: '/events' });
let connection = null;
let activeUsername = '';
let monitorUsername = '';
let monitorTimer = null;

function stopLiveMonitor() {
  if (monitorTimer) {
    clearInterval(monitorTimer);
    monitorTimer = null;
  }
}

function startLiveMonitor(username) {
  stopLiveMonitor();
  monitorUsername = username;

  monitorTimer = setInterval(async () => {
    if (!monitorUsername) return;
    try {
      if (connection) connection.disconnect();
      const nextConnection = new TikTokLiveConnection(monitorUsername, {
        processInitialData: false,
        ...(process.env.SIGN_API_KEY ? { signApiKey: process.env.SIGN_API_KEY } : {}),
      });

      nextConnection.on('connected', (state) => {
        connection = nextConnection;
        stopLiveMonitor();
        broadcast({ event: 'connected', data: { username: monitorUsername, roomId: state.roomId } });
      });

      await nextConnection.connect();
    } catch {}
  }, 30000);
}

function broadcast(payload) {
  const message = JSON.stringify(payload);
  sockets.clients.forEach((client) => {
    if (client.readyState === WebSocket.OPEN) client.send(message);
  });
}

app.post('/api/live/connect', async (req, res) => {
  const username = String(req.body?.username || '').trim().replace(/^@/, '');
  if (!username) return res.status(400).json({ error: 'Username is required' });

  try {
    stopLiveMonitor();
    activeUsername = username;
    monitorUsername = username;
    connection = new TikTokLiveConnection(username, {
      processInitialData: false,
      ...(process.env.SIGN_API_KEY ? { signApiKey: process.env.SIGN_API_KEY } : {}),
    });

    connection.on('connected', (state) => {
      broadcast({ event: 'connected', data: { username, roomId: state.roomId } });
    });

    connection.on('gift', (data) => {
      broadcast({
        event: 'gift',
        data: {
          giftName: data.giftName || data.gift?.name || '',
          repeatCount: data.repeatCount || data.count || 1,
          nickname: data.nickname || data.uniqueId || 'צופה',
          uniqueId: data.uniqueId || '',
          giftType: data.giftType,
          repeatEnd: data.repeatEnd,
        },
      });
    });

    connection.on('follow', (data) => {
      broadcast({
        event: 'follow',
        data: {
          nickname: data.nickname || data.uniqueId || 'עוקב חדש',
          uniqueId: data.uniqueId || '',
        },
      });
    });

    connection.on('like', (data) => {
      broadcast({
        event: 'like',
        data: {
          nickname: data.nickname || data.uniqueId || 'צופה',
          uniqueId: data.uniqueId || '',
          likeCount: data.likeCount || data.count || 1,
        },
      });
    });

    connection.on('chat', (data) => {
      broadcast({
        event: 'chat',
        data: {
          nickname: data.nickname || data.uniqueId || 'צופה',
          comment: data.comment || '',
        },
      });
    });

    connection.on('member', (data) => {
      broadcast({
        event: 'member',
        data: {
          nickname: data.nickname || data.uniqueId || 'צופה',
          uniqueId: data.uniqueId || '',
        },
      });
    });

    connection.on('social', (data) => {
      broadcast({
        event: 'social',
        data,
      });
    });

    connection.on('error', (error) => {
      broadcast({ event: 'error', data: { message: String(error?.message || error) } });
    });

    connection.on('disconnected', () => {
      broadcast({ event: 'disconnected', data: { username } });
    });

    const state = await connection.connect();
    res.json({ ok: true, username, roomId: state.roomId });
  } catch (error) {
    broadcast({ event: 'disconnected', data: { username, error: String(error?.message || error) } });
    startLiveMonitor(username);
    res.status(404).json({ ok: false, error: String(error?.message || error) });
  }
});

app.get('/api/live/status', (_, res) => {
  res.json({ connected: Boolean(connection), username: activeUsername });
});

app.use(express.static(path.join(__dirname, 'dist')));

app.use((req, res, next) => {
  if (req.method !== 'GET') return next();
  res.sendFile(path.join(__dirname, 'dist', 'index.html'));
});

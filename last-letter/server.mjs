#!/usr/bin/env node
/**
 * Unified zero-dependency HTTP + WebSocket server for Last Letter.
 *
 * Serves static web UI files, exposes GET /api/health, redirects /room/<CODE>
 * to /?room=<CODE>, and upgrades /ws to real-time authoritative game rooms.
 *
 * Usage:
 *   node last-letter/server.mjs [--host 0.0.0.0] [--port 8080]
 *   PORT=8080 node last-letter/server.mjs
 */

import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { WordDictionary } from './src/dictionary.js';
import { acceptWebSocket } from './src/wsProtocol.js';
import { RoomManager } from './src/roomManager.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const APP_ROOT = __dirname;
const DICT_PATH = path.join(APP_ROOT, 'data', 'dictionary.txt');

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.mjs': 'application/javascript; charset=utf-8',
  '.txt': 'text/plain; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
};

const PUBLIC_FILES = new Set([
  'index.html',
  'styles.css',
  'src/app.js',
  'src/bot.js',
  'src/dictionary.js',
  'src/gameEngine.js',
  'data/dictionary.txt',
  'data/dictionary.meta.json',
]);

/**
 * Create a Last Letter HTTP + WebSocket server instance.
 * @param {object} [options]
 * @param {WordDictionary} [options.dictionary]
 */
export function createLastLetterServer(options = {}) {
  const dictionary =
    options.dictionary || WordDictionary.fromFrontCoded(fs.readFileSync(DICT_PATH, 'utf8'));
  const roomManager = new RoomManager(dictionary);
  const activeSockets = new Set();

  const server = http.createServer((req, res) => {
    const reqUrl = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
    const pathname = reqUrl.pathname;

    if (req.method !== 'GET' && req.method !== 'HEAD') {
      res.writeHead(405, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Method Not Allowed');
      return;
    }

    // Health check for hosting platforms & monitoring
    if (pathname === '/api/health') {
      const body = JSON.stringify({
        ok: true,
        words: dictionary.size,
        activeRooms: roomManager.activeRoomCount,
        connectedClients: activeSockets.size,
      });
      res.writeHead(200, {
        'Content-Type': 'application/json; charset=utf-8',
        'Cache-Control': 'no-store',
      });
      res.end(req.method === 'HEAD' ? undefined : body);
      return;
    }

    // Friendly room URL redirect: /room/K7M4P2 -> /?room=K7M4P2
    const roomMatch = /^\/room\/([a-zA-Z0-9]{4,12})\/?$/.exec(pathname);
    if (roomMatch) {
      const code = roomMatch[1].toUpperCase();
      res.writeHead(302, { Location: `/?room=${encodeURIComponent(code)}` });
      res.end();
      return;
    }

    // Static asset serving restricted to explicit allowlist inside APP_ROOT
    const relPath = pathname === '/' ? 'index.html' : pathname.replace(/^\/+/, '');
    if (!PUBLIC_FILES.has(relPath)) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Not Found');
      return;
    }

    const fullPath = path.resolve(APP_ROOT, relPath);
    if (!fullPath.startsWith(APP_ROOT + path.sep)) {
      res.writeHead(403, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Forbidden');
      return;
    }

    const ext = path.extname(fullPath);
    const contentType = MIME_TYPES[ext] || 'application/octet-stream';
    const cacheControl =
      relPath === 'data/dictionary.txt' ? 'public, max-age=86400' : 'no-cache';

    fs.readFile(fullPath, (err, data) => {
      if (err) {
        res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('Not Found');
        return;
      }
      res.writeHead(200, {
        'Content-Type': contentType,
        'Content-Length': data.length,
        'Cache-Control': cacheControl,
      });
      res.end(req.method === 'HEAD' ? undefined : data);
    });
  });

  server.on('upgrade', (req, socket, head) => {
    const reqUrl = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);
    if (reqUrl.pathname !== '/ws') {
      socket.write('HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n');
      socket.destroy();
      return;
    }

    const ws = acceptWebSocket(req, socket, head);
    if (!ws) return;

    activeSockets.add(ws);
    ws.sendJson({ type: 'welcome', words: dictionary.size });

    ws.on('message', (raw) => {
      let msg;
      try {
        msg = JSON.parse(raw);
      } catch {
        ws.sendJson({ type: 'error', code: 'BAD_JSON', message: 'Malformed JSON message.' });
        return;
      }
      roomManager.handleMessage(ws, msg);
    });

    ws.on('close', () => {
      activeSockets.delete(ws);
      roomManager.handleDisconnect(ws);
    });
  });

  // Periodic heartbeat & idle room cleanup
  const heartbeat = setInterval(() => {
    for (const ws of activeSockets) {
      ws.ping();
    }
    roomManager.pruneIdleRooms();
  }, 25000);
  heartbeat.unref();

  server.on('close', () => {
    clearInterval(heartbeat);
    for (const ws of activeSockets) {
      ws.close(1001, 'Server shutting down');
    }
    activeSockets.clear();
  });

  return { server, roomManager, dictionary };
}

function parseCliArgs(argv) {
  const args = {
    host: process.env.HOST || '127.0.0.1',
    port: process.env.PORT ? Number(process.env.PORT) : 8080,
  };
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '--host' && argv[i + 1]) {
      args.host = argv[++i];
    } else if (argv[i] === '--port' && argv[i + 1]) {
      args.port = Number(argv[++i]);
    }
  }
  return args;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const { host, port } = parseCliArgs(process.argv.slice(2));
  const { server, dictionary } = createLastLetterServer();
  server.listen(port, host, () => {
    const addr = server.address();
    const boundPort = typeof addr === 'object' && addr ? addr.port : port;
    console.log(
      `Last Letter multiplayer server listening at http://${host}:${boundPort}/ (${dictionary.size.toLocaleString()} words loaded)`
    );
  });
}

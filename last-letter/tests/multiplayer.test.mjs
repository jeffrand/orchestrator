import test from 'node:test';
import assert from 'node:assert/strict';

import { WordDictionary } from '../src/dictionary.js';
import { createLastLetterServer } from '../server.mjs';
import { LOSS_REASON } from '../src/gameEngine.js';

const testDict = WordDictionary.fromWords([
  'star',
  'start',
  'starts',
  'stare',
  'hell',
  'hello',
  'hellcat',
  'hellcats',
  'cat',
  'cats',
  'catsup',
  'apple',
  'apples',
]);

function startTestServer() {
  return new Promise((resolve) => {
    const { server, roomManager } = createLastLetterServer({ dictionary: testDict });
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address();
      resolve({
        server,
        roomManager,
        baseUrl: `http://127.0.0.1:${port}`,
        wsUrl: `ws://127.0.0.1:${port}/ws`,
      });
    });
  });
}

function connectClient(wsUrl) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(wsUrl);
    const queue = [];
    const waiters = [];

    ws.addEventListener('message', (ev) => {
      const msg = JSON.parse(ev.data);
      if (waiters.length > 0) {
        const { predicate, resolve: res } = waiters[0];
        if (!predicate || predicate(msg)) {
          waiters.shift();
          res(msg);
          return;
        }
      }
      queue.push(msg);
    });

    ws.addEventListener('open', () => {
      const api = {
        ws,
        send(obj) {
          ws.send(JSON.stringify(obj));
        },
        nextMessage(predicate = null, timeoutMs = 3000) {
          const idx = queue.findIndex((m) => !predicate || predicate(m));
          if (idx !== -1) {
            return Promise.resolve(queue.splice(idx, 1)[0]);
          }
          return new Promise((res, rej) => {
            const timer = setTimeout(() => {
              rej(new Error('Timed out waiting for WebSocket message'));
            }, timeoutMs);
            waiters.push({
              predicate,
              resolve(m) {
                clearTimeout(timer);
                res(m);
              },
            });
          });
        },
        close() {
          return new Promise((res) => {
            if (ws.readyState === WebSocket.CLOSED) return res();
            ws.addEventListener('close', () => res(), { once: true });
            ws.close();
          });
        },
      };
      resolve(api);
    });

    ws.addEventListener('error', (err) => reject(err));
  });
}

test('HTTP endpoints: health, static UI, room redirect, and path traversal guard', async () => {
  const { server, baseUrl } = await startTestServer();
  try {
    const healthRes = await fetch(`${baseUrl}/api/health`);
    assert.equal(healthRes.status, 200);
    const health = await healthRes.json();
    assert.equal(health.ok, true);
    assert.equal(health.words, testDict.size);
    assert.equal(health.activeRooms, 0);

    const indexRes = await fetch(`${baseUrl}/`);
    assert.equal(indexRes.status, 200);
    const html = await indexRes.text();
    assert.ok(html.includes('Last Letter'));

    const redirectRes = await fetch(`${baseUrl}/room/abc123`, { redirect: 'manual' });
    assert.equal(redirectRes.status, 302);
    assert.equal(redirectRes.headers.get('location'), '/?room=ABC123');

    const traversalRes = await fetch(`${baseUrl}/../README.md`);
    assert.equal(traversalRes.status, 404);
  } finally {
    await new Promise((r) => server.close(r));
  }
});

test('two remote clients play a full live multiplayer match with turn enforcement, spectators, and reconnect', async () => {
  const { server, wsUrl } = await startTestServer();
  let p1;
  let p2;
  let spec;
  let p2Reconnect;

  try {
    // 1. Player 1 connects and creates a room
    p1 = await connectClient(wsUrl);
    const welcome1 = await p1.nextMessage((m) => m.type === 'welcome');
    assert.equal(welcome1.words, testDict.size);

    p1.send({ type: 'create_room', playerName: 'Alice', targetWins: 2 });
    const joined1 = await p1.nextMessage((m) => m.type === 'room_joined');
    assert.equal(joined1.seatIndex, 0);
    assert.match(joined1.roomCode, /^[A-Z2-9]{6}$/);
    assert.equal(joined1.room.ready, false);
    assert.ok(joined1.seatToken);

    const roomCode = joined1.roomCode;

    // 2. Player 1 cannot play before opponent joins
    p1.send({ type: 'play_letter', letter: 'h' });
    const waitErr = await p1.nextMessage((m) => m.type === 'error');
    assert.match(waitErr.message, /Wait for your opponent/i);

    // 3. Player 2 joins via the room code
    p2 = await connectClient(wsUrl);
    await p2.nextMessage((m) => m.type === 'welcome');

    p2.send({ type: 'join_room', roomCode, playerName: 'Bob' });
    const [joined2, p1Ready] = await Promise.all([
      p2.nextMessage((m) => m.type === 'room_joined'),
      p1.nextMessage((m) => m.type === 'room_state'),
    ]);
    assert.equal(joined2.seatIndex, 1);
    assert.equal(joined2.room.ready, true);
    assert.equal(p1Ready.room.ready, true);
    assert.equal(p1Ready.room.game.players[0].name, 'Alice');
    assert.equal(p1Ready.room.game.players[1].name, 'Bob');

    const p2Token = joined2.seatToken;

    // 4. Out-of-turn move by Player 2 is rejected by server
    p2.send({ type: 'play_letter', letter: 'h' });
    const turnErr = await p2.nextMessage((m) => m.type === 'error');
    assert.match(turnErr.message, /Wait for your turn/i);

    // 5. Third client joins as Spectator and cannot play letters
    spec = await connectClient(wsUrl);
    await spec.nextMessage((m) => m.type === 'welcome');
    spec.send({ type: 'join_room', roomCode, playerName: 'Watcher' });
    const specJoined = await spec.nextMessage((m) => m.type === 'room_joined');
    assert.equal(specJoined.seatIndex, null);
    assert.equal(specJoined.room.spectatorCount, 1);

    spec.send({ type: 'play_letter', letter: 'h' });
    const specErr = await spec.nextMessage((m) => m.type === 'error');
    assert.match(specErr.message, /Spectators/i);

    // Drain spectator-join presence broadcast on p1/p2
    await p1.nextMessage((m) => m.type === 'room_state');
    await p2.nextMessage((m) => m.type === 'room_state');

    // 6. Alternate spelling H - E - L - L - O (P1 finishes "hello" -> P1 loses, Bob wins Round 1!)
    const moves = [
      [p1, 'h'],
      [p2, 'e'],
      [p1, 'l'],
      [p2, 'l'],
      [p1, 'o'],
    ];
    let lastP2State = null;
    for (const [player, letter] of moves) {
      player.send({ type: 'play_letter', letter });
      const [s1, s2, sSpec] = await Promise.all([
        p1.nextMessage((m) => m.type === 'room_state' && m.lastEvent?.letter === letter),
        p2.nextMessage((m) => m.type === 'room_state' && m.lastEvent?.letter === letter),
        spec.nextMessage((m) => m.type === 'room_state' && m.lastEvent?.letter === letter),
      ]);
      assert.equal(s1.room.game.fragment, s2.room.game.fragment);
      assert.equal(s2.room.game.fragment, sSpec.room.game.fragment);
      lastP2State = s2;
    }

    assert.equal(lastP2State.room.game.status, 'round_over');
    assert.equal(lastP2State.room.game.outcome.reason, LOSS_REASON.FINISHED);
    assert.equal(lastP2State.room.game.outcome.loserIndex, 0);
    assert.equal(lastP2State.room.game.outcome.winnerIndex, 1);
    assert.equal(lastP2State.room.game.players[1].score, 1);

    // 7. Player 2 disconnects, server marks seat 1 offline, then Player 2 reconnects with seatToken
    await p2.close();
    const p1SawDrop = await p1.nextMessage(
      (m) => m.type === 'room_state' && m.room.seats[1].connected === false
    );
    assert.equal(p1SawDrop.room.seats[1].connected, false);

    p2Reconnect = await connectClient(wsUrl);
    await p2Reconnect.nextMessage((m) => m.type === 'welcome');
    p2Reconnect.send({ type: 'join_room', roomCode, seatToken: p2Token, playerName: 'Bob' });
    const [rejoined2, p1SawReturn] = await Promise.all([
      p2Reconnect.nextMessage((m) => m.type === 'room_joined'),
      p1.nextMessage((m) => m.type === 'room_state' && m.room.seats[1].connected === true),
    ]);
    assert.equal(rejoined2.seatIndex, 1);
    assert.equal(rejoined2.room.game.players[1].score, 1);
    assert.equal(p1SawReturn.room.seats[1].connected, true);

    // 8. Start Round 2 -> Bob (seat 1) goes first!
    p2Reconnect.send({ type: 'next_round' });
    const [r2P1, r2P2] = await Promise.all([
      p1.nextMessage((m) => m.type === 'room_state' && m.room.game.roundNumber === 2),
      p2Reconnect.nextMessage((m) => m.type === 'room_state' && m.room.game.roundNumber === 2),
    ]);
    assert.equal(r2P1.room.game.currentPlayerIndex, 1);
    assert.equal(r2P2.room.game.status, 'playing');

    // Round 2: Bob plays 'c', Alice plays 'z' ("cz" impossible!) -> Bob wins match 2-0!
    p2Reconnect.send({ type: 'play_letter', letter: 'c' });
    await Promise.all([
      p1.nextMessage((m) => m.type === 'room_state' && m.room.game.fragment === 'c'),
      p2Reconnect.nextMessage((m) => m.type === 'room_state' && m.room.game.fragment === 'c'),
    ]);

    p1.send({ type: 'play_letter', letter: 'z' });
    const [endP1, endP2] = await Promise.all([
      p1.nextMessage((m) => m.type === 'room_state' && m.room.game.status === 'match_over'),
      p2Reconnect.nextMessage((m) => m.type === 'room_state' && m.room.game.status === 'match_over'),
    ]);
    assert.equal(endP1.room.game.outcome.reason, LOSS_REASON.IMPOSSIBLE);
    assert.equal(endP1.room.game.outcome.winnerIndex, 1);
    assert.equal(endP2.room.game.players[1].score, 2);
  } finally {
    await Promise.all([
      p1?.close(),
      p2?.close(),
      p2Reconnect?.close(),
      spec?.close(),
    ]);
    await new Promise((r) => server.close(r));
  }
});

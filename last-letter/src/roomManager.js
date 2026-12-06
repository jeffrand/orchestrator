/**
 * Authoritative multiplayer room manager for Last Letter.
 *
 * Each room owns one server-side GameEngine instance, two player seats (0 and 1)
 * with reconnect seat tokens, optional spectators, and live state broadcast.
 */

import crypto from 'node:crypto';
import { GameEngine, LOSS_REASON } from './gameEngine.js';

const ROOM_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const ROOM_CODE_LENGTH = 6;
const ROOM_IDLE_TTL_MS = 30 * 60 * 1000;

function generateRoomCode(existing) {
  for (let attempt = 0; attempt < 20; attempt++) {
    const bytes = crypto.randomBytes(ROOM_CODE_LENGTH);
    let code = '';
    for (let i = 0; i < ROOM_CODE_LENGTH; i++) {
      code += ROOM_ALPHABET[bytes[i] % ROOM_ALPHABET.length];
    }
    if (!existing.has(code)) return code;
  }
  return crypto.randomBytes(4).toString('hex').toUpperCase();
}

function generateToken() {
  return crypto.randomBytes(16).toString('hex');
}

function cleanName(raw, fallback) {
  const s = String(raw || '').trim().slice(0, 20);
  return s || fallback;
}

export class RoomManager {
  /**
   * @param {import('./dictionary.js').WordDictionary} dictionary
   */
  constructor(dictionary) {
    this.dictionary = dictionary;
    this.rooms = new Map(); // code -> room
    this.clientToMembership = new Map(); // client -> { code, seatIndex, token }
  }

  get activeRoomCount() {
    return this.rooms.size;
  }

  /**
   * Remove rooms with zero connected clients that have been idle past TTL.
   */
  pruneIdleRooms(now = Date.now()) {
    for (const [code, room] of this.rooms.entries()) {
      if (room.clients.size === 0 && now - room.lastActivityAt > ROOM_IDLE_TTL_MS) {
        this.rooms.delete(code);
      }
    }
  }

  /**
   * Handle a parsed JSON message from a WebSocket client.
   * @param {object} client - WsConnection (or mock with .sendJson(obj))
   * @param {object} msg
   */
  handleMessage(client, msg) {
    if (!msg || typeof msg !== 'object') {
      return this._sendError(client, 'Invalid message payload.');
    }

    switch (msg.type) {
      case 'create_room':
        return this._handleCreateRoom(client, msg);
      case 'join_room':
        return this._handleJoinRoom(client, msg);
      case 'leave_room':
        return this.handleDisconnect(client);
      case 'play_letter':
        return this._handlePlayLetter(client, msg);
      case 'concede':
        return this._handleConcede(client);
      case 'next_round':
        return this._handleNextRound(client);
      case 'reset_match':
        return this._handleResetMatch(client, msg);
      case 'update_name':
        return this._handleUpdateName(client, msg);
      default:
        return this._sendError(client, `Unknown message type: ${String(msg.type)}`);
    }
  }

  /**
   * Clean up when a client disconnects or explicitly leaves a room.
   */
  handleDisconnect(client) {
    const membership = this.clientToMembership.get(client);
    if (!membership) return;
    this.clientToMembership.delete(client);

    const room = this.rooms.get(membership.code);
    if (!room) return;

    room.clients.delete(client);
    if (membership.seatIndex === 0 || membership.seatIndex === 1) {
      if (room.seats[membership.seatIndex].client === client) {
        room.seats[membership.seatIndex].client = null;
      }
    }
    room.lastActivityAt = Date.now();
    this._broadcastRoomState(room);
  }

  _handleCreateRoom(client, msg) {
    this.handleDisconnect(client);
    this.pruneIdleRooms();

    const code = generateRoomCode(this.rooms);
    const parsedTarget = Number(msg.targetWins);
    const targetWins = Number.isInteger(parsedTarget) && parsedTarget >= 0 && parsedTarget <= 10 ? parsedTarget : 3;
    const player1Name = cleanName(msg.playerName, 'Player 1');

    const engine = new GameEngine(this.dictionary, {
      mode: 'pvp',
      targetWins,
      player1Name,
      player2Name: 'Waiting…',
    });

    const token0 = generateToken();
    const room = {
      code,
      engine,
      seats: [
        { claimed: true, token: token0, client },
        { claimed: false, token: null, client: null },
      ],
      clients: new Set([client]),
      createdAt: Date.now(),
      lastActivityAt: Date.now(),
    };

    this.rooms.set(code, room);
    this.clientToMembership.set(client, { code, seatIndex: 0, token: token0 });

    client.sendJson({
      type: 'room_joined',
      roomCode: code,
      seatIndex: 0,
      seatToken: token0,
      room: this._serializeRoom(room),
    });
  }

  _handleJoinRoom(client, msg) {
    this.handleDisconnect(client);
    this.pruneIdleRooms();

    const code = String(msg.roomCode || '').trim().toUpperCase();
    const room = this.rooms.get(code);
    if (!room) {
      return this._sendError(client, `Room "${code || '?'}" was not found. Double-check the code or create a new room.`, 'ROOM_NOT_FOUND');
    }

    let seatIndex = null;
    let seatToken = null;
    const requestedToken = typeof msg.seatToken === 'string' && msg.seatToken ? msg.seatToken : null;

    // 1. Reclaim existing seat if seatToken matches
    if (requestedToken) {
      for (let i = 0; i < 2; i++) {
        if (room.seats[i].claimed && room.seats[i].token === requestedToken) {
          // Kick stale socket for this seat if still attached
          if (room.seats[i].client && room.seats[i].client !== client) {
            room.clients.delete(room.seats[i].client);
            this.clientToMembership.delete(room.seats[i].client);
          }
          seatIndex = i;
          seatToken = requestedToken;
          room.seats[i].client = client;
          if (typeof msg.playerName === 'string' && msg.playerName.trim()) {
            room.engine.players[i].name = cleanName(msg.playerName, `Player ${i + 1}`);
          }
          break;
        }
      }
    }

    // 2. Otherwise claim first open seat (typically Seat 1 / Player 2)
    if (seatIndex === null) {
      for (let i = 0; i < 2; i++) {
        if (!room.seats[i].claimed) {
          seatIndex = i;
          seatToken = generateToken();
          room.seats[i] = { claimed: true, token: seatToken, client };
          room.engine.players[i].name = cleanName(msg.playerName, `Player ${i + 1}`);
          break;
        }
      }
    }

    // 3. If both seats are already claimed, join as Spectator (seatIndex === null)
    room.clients.add(client);
    room.lastActivityAt = Date.now();
    this.clientToMembership.set(client, { code, seatIndex, token: seatToken });

    client.sendJson({
      type: 'room_joined',
      roomCode: code,
      seatIndex,
      seatToken,
      room: this._serializeRoom(room),
    });

    this._broadcastRoomState(room, client);
  }

  _requireSeatedRoom(client) {
    const membership = this.clientToMembership.get(client);
    if (!membership) {
      this._sendError(client, 'You are not connected to a room.');
      return null;
    }
    const room = this.rooms.get(membership.code);
    if (!room) {
      this._sendError(client, 'Room no longer exists.');
      return null;
    }
    if (membership.seatIndex !== 0 && membership.seatIndex !== 1) {
      this._sendError(client, 'Spectators cannot make moves.');
      return null;
    }
    return { room, seatIndex: membership.seatIndex };
  }

  _handlePlayLetter(client, msg) {
    const ctx = this._requireSeatedRoom(client);
    if (!ctx) return;
    const { room, seatIndex } = ctx;

    if (!room.seats[0].claimed || !room.seats[1].claimed) {
      return this._sendError(client, 'Wait for your opponent to join before playing.');
    }

    if (room.engine.status !== 'playing') {
      return this._sendError(client, 'Round is already over.');
    }

    if (room.engine.currentPlayerIndex !== seatIndex) {
      return this._sendError(client, 'Wait for your turn.');
    }

    const res = room.engine.playLetter(msg.letter);
    if (!res.accepted) {
      return this._sendError(client, res.error || 'Invalid letter.');
    }

    room.lastActivityAt = Date.now();
    this._broadcastRoomState(room, null, {
      lastEvent: {
        kind: 'letter',
        letter: res.move.letter,
        playerIndex: seatIndex,
        isRealWord: res.move.isRealWord,
        roundEnded: res.status !== 'playing',
      },
    });
  }

  _handleConcede(client) {
    const ctx = this._requireSeatedRoom(client);
    if (!ctx) return;
    const { room, seatIndex } = ctx;

    if (!room.seats[0].claimed || !room.seats[1].claimed) {
      return this._sendError(client, 'Opponent has not joined yet.');
    }

    if (room.engine.status !== 'playing') {
      return this._sendError(client, 'Round is already over.');
    }

    if (room.engine.currentPlayerIndex !== seatIndex) {
      return this._sendError(client, 'You can only give up on your own turn.');
    }

    const res = room.engine.concedeRound(LOSS_REASON.RESIGNED);
    if (!res.accepted) {
      return this._sendError(client, res.error || 'Cannot concede.');
    }

    room.lastActivityAt = Date.now();
    this._broadcastRoomState(room, null, {
      lastEvent: { kind: 'concede', playerIndex: seatIndex, roundEnded: true },
    });
  }

  _handleNextRound(client) {
    const ctx = this._requireSeatedRoom(client);
    if (!ctx) return;
    const { room } = ctx;

    if (room.engine.status === 'playing') {
      return this._sendError(client, 'Round is still in progress.');
    }

    room.engine.startNextRound();
    room.lastActivityAt = Date.now();
    this._broadcastRoomState(room, null, { lastEvent: { kind: 'next_round' } });
  }

  _handleResetMatch(client, msg) {
    const ctx = this._requireSeatedRoom(client);
    if (!ctx) return;
    const { room } = ctx;

    const opts = {};
    const parsedTarget = Number(msg.targetWins);
    if (Number.isInteger(parsedTarget) && parsedTarget >= 0 && parsedTarget <= 10) {
      opts.targetWins = parsedTarget;
    }

    room.engine.resetMatch(opts);
    room.lastActivityAt = Date.now();
    this._broadcastRoomState(room, null, { lastEvent: { kind: 'reset_match' } });
  }

  _handleUpdateName(client, msg) {
    const ctx = this._requireSeatedRoom(client);
    if (!ctx) return;
    const { room, seatIndex } = ctx;

    room.engine.players[seatIndex].name = cleanName(msg.playerName, `Player ${seatIndex + 1}`);
    room.lastActivityAt = Date.now();
    this._broadcastRoomState(room);
  }

  _serializeRoom(room) {
    let spectatorCount = 0;
    for (const c of room.clients) {
      const m = this.clientToMembership.get(c);
      if (!m || m.seatIndex === null) spectatorCount += 1;
    }

    return {
      code: room.code,
      ready: room.seats[0].claimed && room.seats[1].claimed,
      seats: room.seats.map((s) => ({
        claimed: s.claimed,
        connected: Boolean(s.client),
      })),
      spectatorCount,
      game: room.engine.getState(),
    };
  }

  _broadcastRoomState(room, excludeClient = null, extra = {}) {
    const payload = {
      type: 'room_state',
      room: this._serializeRoom(room),
      ...extra,
    };
    for (const client of room.clients) {
      if (client === excludeClient) continue;
      client.sendJson(payload);
    }
  }

  _sendError(client, message, code = 'ERROR') {
    client.sendJson({ type: 'error', code, message });
  }
}

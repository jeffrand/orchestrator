import { WordDictionary } from './dictionary.js';
import { GameEngine, LOSS_REASON } from './gameEngine.js';
import { chooseBotMove } from './bot.js';

const KEYBOARD_ROWS = ['qwertyuiop', 'asdfghjkl', 'zxcvbnm'];

const dom = {
  modePvpBtn: document.getElementById('modePvpBtn'),
  modeOnlineBtn: document.getElementById('modeOnlineBtn'),
  modeBotBtn: document.getElementById('modeBotBtn'),
  rulesBtn: document.getElementById('rulesBtn'),
  settingsBtn: document.getElementById('settingsBtn'),
  themeBtn: document.getElementById('themeBtn'),

  onlinePanel: document.getElementById('onlinePanel'),
  onlineLobby: document.getElementById('onlineLobby'),
  onlineNameInput: document.getElementById('onlineNameInput'),
  createRoomBtn: document.getElementById('createRoomBtn'),
  joinRoomForm: document.getElementById('joinRoomForm'),
  joinCodeInput: document.getElementById('joinCodeInput'),
  onlineRoomBar: document.getElementById('onlineRoomBar'),
  roomCodeBadge: document.getElementById('roomCodeBadge'),
  seatBadge: document.getElementById('seatBadge'),
  presenceDot: document.getElementById('presenceDot'),
  presenceText: document.getElementById('presenceText'),
  copyInviteBtn: document.getElementById('copyInviteBtn'),
  leaveRoomBtn: document.getElementById('leaveRoomBtn'),
  onlineAlert: document.getElementById('onlineAlert'),

  playerCards: [document.getElementById('playerCard0'), document.getElementById('playerCard1')],
  playerNames: [document.getElementById('playerName0'), document.getElementById('playerName1')],
  turnPills: [document.getElementById('turnPill0'), document.getElementById('turnPill1')],
  scorePips: [document.getElementById('scorePips0'), document.getElementById('scorePips1')],
  scoreNums: [document.getElementById('scoreNum0'), document.getElementById('scoreNum1')],

  roundLabel: document.getElementById('roundLabel'),
  matchGoalLabel: document.getElementById('matchGoalLabel'),
  timerBadge: document.getElementById('timerBadge'),

  calloutDot: document.getElementById('calloutDot'),
  turnCalloutText: document.getElementById('turnCalloutText'),
  resignBtn: document.getElementById('resignBtn'),
  restartBtn: document.getElementById('restartBtn'),

  tileStage: document.getElementById('tileStage'),
  statusPill: document.getElementById('statusPill'),
  dictMeta: document.getElementById('dictMeta'),

  outcomePanel: document.getElementById('outcomePanel'),
  outcomeKicker: document.getElementById('outcomeKicker'),
  outcomeTitle: document.getElementById('outcomeTitle'),
  outcomeDetail: document.getElementById('outcomeDetail'),
  winnerBadge: document.getElementById('winnerBadge'),
  nextRoundBtn: document.getElementById('nextRoundBtn'),
  analysisBox: document.getElementById('analysisBox'),
  analysisHeading: document.getElementById('analysisHeading'),
  analysisChips: document.getElementById('analysisChips'),

  keyboard: document.getElementById('keyboard'),
  keyboardHint: document.getElementById('keyboardHint'),
  historyCard: document.getElementById('historyCard'),
  historyCount: document.getElementById('historyCount'),
  historyList: document.getElementById('historyList'),
  srAnnouncer: document.getElementById('srAnnouncer'),

  rulesDialog: document.getElementById('rulesDialog'),
  settingsDialog: document.getElementById('settingsDialog'),
  settingsForm: document.getElementById('settingsForm'),
  inputP1: document.getElementById('inputP1'),
  inputP2: document.getElementById('inputP2'),
  selectTargetWins: document.getElementById('selectTargetWins'),
  selectTimer: document.getElementById('selectTimer'),
  selectBotDiff: document.getElementById('selectBotDiff'),
  checkSound: document.getElementById('checkSound'),
};

let dictionary = null;
let engine = null;
let appMode = 'pvp'; // 'pvp' | 'online' | 'bot'
let turnSeconds = 0;
let remainingSeconds = 0;
let timerInterval = null;
let botTimeout = null;
let soundEnabled = true;
let audioCtx = null;
let copyFeedbackTimer = null;

// Online multiplayer WebSocket state
const online = {
  ws: null,
  connected: false,
  connecting: false,
  roomCode: null,
  seatIndex: null, // 0, 1, or null (spectator)
  seatToken: null,
  room: null, // serialized room snapshot from server
  error: '',
  pendingAction: null, // () => void once socket opens
  reconnectAttempts: 0,
  reconnectTimer: null,
  manualClose: false,
};

const keyButtons = new Map();

function storageGet(store, key) {
  try {
    return store.getItem(key);
  } catch {
    return null;
  }
}

function storageSet(store, key, value) {
  try {
    store.setItem(key, value);
  } catch {
    // Ignore storage quota/privacy mode errors.
  }
}

function playTone(freq, durationMs, type = 'triangle', gainLevel = 0.06) {
  if (!soundEnabled) return;
  try {
    const AudioContextCtor = window.AudioContext || window.webkitAudioContext;
    if (!AudioContextCtor) return;
    if (!audioCtx) audioCtx = new AudioContextCtor();
    if (audioCtx.state === 'suspended') audioCtx.resume();

    const osc = audioCtx.createOscillator();
    const gain = audioCtx.createGain();
    osc.type = type;
    osc.frequency.value = freq;
    gain.gain.setValueAtTime(gainLevel, audioCtx.currentTime);
    gain.gain.exponentialRampToValueAtTime(0.001, audioCtx.currentTime + durationMs / 1000);
    osc.connect(gain);
    gain.connect(audioCtx.destination);
    osc.start();
    osc.stop(audioCtx.currentTime + durationMs / 1000);
  } catch {
    // Ignore Web Audio errors when autoplay is blocked.
  }
}

function playTileSound(isRealWord) {
  playTone(isRealWord ? 540 : 420, 75, 'triangle', 0.05);
}

function playLossSound() {
  playTone(230, 140, 'sawtooth', 0.05);
  setTimeout(() => playTone(165, 220, 'sawtooth', 0.05), 110);
}

function announce(text) {
  dom.srAnnouncer.textContent = '';
  requestAnimationFrame(() => {
    dom.srAnnouncer.textContent = text;
  });
}

function clearTimers() {
  if (timerInterval) {
    clearInterval(timerInterval);
    timerInterval = null;
  }
  if (botTimeout) {
    clearTimeout(botTimeout);
    botTimeout = null;
  }
}

function resetTurnTimer() {
  if (timerInterval) {
    clearInterval(timerInterval);
    timerInterval = null;
  }
  if (appMode === 'online' || !engine || engine.status !== 'playing' || turnSeconds <= 0) {
    dom.timerBadge.hidden = true;
    dom.timerBadge.classList.remove('is-urgent');
    return;
  }

  remainingSeconds = turnSeconds;
  dom.timerBadge.hidden = false;
  dom.timerBadge.textContent = `${remainingSeconds}s`;
  dom.timerBadge.classList.toggle('is-urgent', remainingSeconds <= 5);

  timerInterval = setInterval(() => {
    remainingSeconds -= 1;
    if (remainingSeconds <= 0) {
      clearInterval(timerInterval);
      timerInterval = null;
      dom.timerBadge.textContent = '0s';
      const result = engine.concedeRound(LOSS_REASON.TIMEOUT);
      if (result.accepted) {
        playLossSound();
        render();
      }
      return;
    }
    dom.timerBadge.textContent = `${remainingSeconds}s`;
    dom.timerBadge.classList.toggle('is-urgent', remainingSeconds <= 5);
  }, 1000);
}

function buildKeyboard() {
  dom.keyboard.innerHTML = '';
  keyButtons.clear();

  for (const row of KEYBOARD_ROWS) {
    const rowEl = document.createElement('div');
    rowEl.className = 'kb-row';
    for (const ch of row) {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'key-btn';
      btn.textContent = ch.toUpperCase();
      btn.dataset.letter = ch;
      btn.setAttribute('aria-label', `Add letter ${ch.toUpperCase()}`);
      btn.addEventListener('click', () => handleLetterInput(ch));
      rowEl.appendChild(btn);
      keyButtons.set(ch, btn);
    }
    dom.keyboard.appendChild(rowEl);
  }
}

function flashKey(letter) {
  const btn = keyButtons.get(letter);
  if (!btn) return;
  btn.classList.add('is-pressed');
  setTimeout(() => btn.classList.remove('is-pressed'), 120);
}

/* =========================
 * Online WebSocket Helpers
 * ========================= */

function getWsUrl() {
  const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  return `${proto}//${window.location.host}/ws`;
}

function getInviteUrl(roomCode) {
  const url = new URL(window.location.href);
  url.search = '';
  url.hash = '';
  url.pathname = '/';
  url.searchParams.set('room', roomCode);
  return url.toString();
}

function setRoomUrlParam(roomCode) {
  try {
    const url = new URL(window.location.href);
    if (roomCode) {
      url.searchParams.set('room', roomCode);
    } else {
      url.searchParams.delete('room');
    }
    window.history.replaceState(null, '', url.toString());
  } catch {
    // Ignore history API restrictions
  }
}

function getSavedSeatToken(roomCode) {
  return storageGet(window.sessionStorage, `last-letter-seat-${roomCode}`);
}

function saveSeatToken(roomCode, token) {
  if (!roomCode || !token) return;
  storageSet(window.sessionStorage, `last-letter-seat-${roomCode}`, token);
}

function getOnlineDisplayName() {
  const raw = dom.onlineNameInput.value.trim();
  if (raw) {
    storageSet(window.localStorage, 'last-letter-online-name', raw);
    return raw;
  }
  return storageGet(window.localStorage, 'last-letter-online-name') || '';
}

function setOnlineError(msg) {
  online.error = msg || '';
  render();
}

function wsSend(obj) {
  if (!online.ws || online.ws.readyState !== WebSocket.OPEN) return false;
  online.ws.send(JSON.stringify(obj));
  return true;
}

function connectWebSocket(onOpenAction) {
  if (online.reconnectTimer) {
    clearTimeout(online.reconnectTimer);
    online.reconnectTimer = null;
  }

  online.error = '';
  online.manualClose = false;

  if (online.ws && online.ws.readyState === WebSocket.OPEN) {
    if (onOpenAction) onOpenAction();
    return;
  }

  online.pendingAction = onOpenAction || online.pendingAction;
  if (online.ws && online.ws.readyState === WebSocket.CONNECTING) {
    return;
  }

  online.connecting = true;
  render();

  let ws;
  try {
    ws = new WebSocket(getWsUrl());
  } catch {
    online.connecting = false;
    setOnlineError('WebSocket connection is unavailable here. Start the multiplayer server with: node last-letter/server.mjs');
    return;
  }

  online.ws = ws;

  ws.addEventListener('open', () => {
    online.connected = true;
    online.connecting = false;
    online.reconnectAttempts = 0;
    online.error = '';

    const action = online.pendingAction;
    online.pendingAction = null;

    if (action) {
      action();
    } else if (online.roomCode) {
      // Rejoin room seamlessly after drop
      wsSend({
        type: 'join_room',
        roomCode: online.roomCode,
        seatToken: online.seatToken || getSavedSeatToken(online.roomCode),
        playerName: getOnlineDisplayName(),
      });
    }
    render();
  });

  ws.addEventListener('message', (ev) => {
    let msg;
    try {
      msg = JSON.parse(ev.data);
    } catch {
      return;
    }
    handleServerMessage(msg);
  });

  ws.addEventListener('close', () => {
    const wasConnected = online.connected;
    online.connected = false;
    online.connecting = false;
    online.ws = null;

    if (online.manualClose) {
      render();
      return;
    }

    if (!wasConnected && !online.roomCode) {
      setOnlineError('Could not connect to multiplayer server. Run `node last-letter/server.mjs` for Online rooms.');
      return;
    }

    // Attempt automatic reconnect when inside a room
    if (appMode === 'online' && online.roomCode && online.reconnectAttempts < 5) {
      online.reconnectAttempts += 1;
      const delay = Math.min(4000, 600 * online.reconnectAttempts);
      online.error = `Connection lost — reconnecting (${online.reconnectAttempts}/5)…`;
      render();
      online.reconnectTimer = setTimeout(() => {
        online.reconnectTimer = null;
        connectWebSocket();
      }, delay);
    } else if (online.roomCode) {
      setOnlineError('Disconnected from room. Reload or rejoin with your room code.');
    } else {
      render();
    }
  });
}

function handleServerMessage(msg) {
  if (msg.type === 'welcome') {
    if (msg.words && !dictionary) {
      dom.dictMeta.textContent = `${Number(msg.words).toLocaleString()} English words (server)`;
    }
    return;
  }

  if (msg.type === 'error') {
    online.error = msg.message || 'Server rejected action.';
    if (msg.code === 'ROOM_NOT_FOUND') {
      online.roomCode = null;
      online.room = null;
      online.seatIndex = null;
      online.seatToken = null;
      setRoomUrlParam(null);
    }
    render();
    return;
  }

  if (msg.type === 'room_joined') {
    online.error = '';
    online.roomCode = msg.roomCode;
    online.seatIndex = msg.seatIndex;
    online.seatToken = msg.seatToken || null;
    online.room = msg.room;
    if (msg.seatToken) {
      saveSeatToken(msg.roomCode, msg.seatToken);
    }
    setRoomUrlParam(msg.roomCode);
    render();
    return;
  }

  if (msg.type === 'room_state') {
    online.error = '';
    online.room = msg.room;

    if (msg.lastEvent) {
      if (msg.lastEvent.kind === 'letter') {
        flashKey(msg.lastEvent.letter);
        if (msg.lastEvent.roundEnded) {
          playLossSound();
        } else {
          playTileSound(msg.lastEvent.isRealWord);
        }
      } else if (msg.lastEvent.kind === 'concede') {
        playLossSound();
      }
    }

    const g = msg.room.game;
    if (g.outcome) {
      announce(`${g.outcome.loserName} loses. ${g.outcome.winnerName} wins Round ${g.outcome.roundNumber}.`);
    } else if (msg.lastEvent?.kind === 'letter') {
      const active = g.players[g.currentPlayerIndex];
      announce(
        `Letter ${msg.lastEvent.letter.toUpperCase()} added. Current letters: ${g.fragment.toUpperCase()}. ${active.name}'s turn.`
      );
    }
    render();
  }
}

function createOnlineRoom() {
  const playerName = getOnlineDisplayName() || 'Player 1';
  const targetWins = engine ? engine.targetWins : 3;
  connectWebSocket(() => {
    wsSend({ type: 'create_room', playerName, targetWins });
  });
}

function joinOnlineRoom(rawCode) {
  const code = String(rawCode || '').trim().toUpperCase();
  if (!code) {
    setOnlineError('Enter a room code to join.');
    return;
  }
  const playerName = getOnlineDisplayName() || 'Player 2';
  const savedToken = getSavedSeatToken(code);
  connectWebSocket(() => {
    wsSend({ type: 'join_room', roomCode: code, playerName, seatToken: savedToken });
  });
}

function leaveOnlineRoom(closeSocket = false) {
  if (online.reconnectTimer) {
    clearTimeout(online.reconnectTimer);
    online.reconnectTimer = null;
  }
  if (online.ws && online.ws.readyState === WebSocket.OPEN && online.roomCode) {
    wsSend({ type: 'leave_room' });
  }
  online.roomCode = null;
  online.seatIndex = null;
  online.seatToken = null;
  online.room = null;
  online.error = '';
  online.pendingAction = null;
  setRoomUrlParam(null);

  if (closeSocket && online.ws) {
    online.manualClose = true;
    online.ws.close();
    online.ws = null;
    online.connected = false;
    online.connecting = false;
  }
  render();
}

async function copyInviteLink(buttonEl = dom.copyInviteBtn) {
  if (!online.roomCode) return;
  const inviteUrl = getInviteUrl(online.roomCode);
  let copied = false;

  if (navigator.clipboard && navigator.clipboard.writeText) {
    try {
      await navigator.clipboard.writeText(inviteUrl);
      copied = true;
    } catch {
      copied = false;
    }
  }

  if (!copied) {
    window.prompt('Share this link with Player 2:', inviteUrl);
    return;
  }

  const origText = buttonEl.textContent;
  buttonEl.textContent = 'Copied Link ✓';
  if (copyFeedbackTimer) clearTimeout(copyFeedbackTimer);
  copyFeedbackTimer = setTimeout(() => {
    buttonEl.textContent = origText;
  }, 1800);
}

/* =========================
 * Local + Bot Turn Logic
 * ========================= */

function isBotTurn(state) {
  return appMode === 'bot' && state.status === 'playing' && state.currentPlayerIndex === 1;
}

function scheduleBotIfNeeded() {
  if (botTimeout) {
    clearTimeout(botTimeout);
    botTimeout = null;
  }
  if (appMode !== 'bot' || !engine) return;
  const state = engine.getState();
  if (!isBotTurn(state)) return;

  botTimeout = setTimeout(() => {
    botTimeout = null;
    if (appMode !== 'bot' || !engine || engine.status !== 'playing' || engine.currentPlayerIndex !== 1) return;
    const { letter } = chooseBotMove(dictionary, engine.fragment, engine.botDifficulty);
    executeLocalMove(letter);
  }, 520);
}

function canHumanInputLetter() {
  if (appMode === 'online') {
    if (!online.room || !online.room.ready) return false;
    const g = online.room.game;
    if (g.status !== 'playing') return false;
    return online.seatIndex === g.currentPlayerIndex;
  }
  if (!engine || engine.status !== 'playing') return false;
  return !isBotTurn(engine.getState());
}

function handleLetterInput(letter) {
  if (!canHumanInputLetter()) return;

  if (appMode === 'online') {
    flashKey(letter);
    wsSend({ type: 'play_letter', letter });
    return;
  }

  executeLocalMove(letter);
}

function executeLocalMove(letter) {
  flashKey(letter);
  const res = engine.playLetter(letter);
  if (!res.accepted) return;

  if (res.status === 'playing') {
    playTileSound(res.move.isRealWord);
    const state = engine.getState();
    const active = state.players[state.currentPlayerIndex];
    announce(
      `Letter ${letter.toUpperCase()} added. Current letters: ${state.fragment.toUpperCase()}. ${active.name}'s turn.`
    );
    resetTurnTimer();
  } else {
    clearTimers();
    playLossSound();
    const o = res.outcome;
    announce(`${o.loserName} loses. ${o.winnerName} wins Round ${o.roundNumber}.`);
  }

  render();
  scheduleBotIfNeeded();
}

/* =========================
 * Rendering
 * ========================= */

function getDisplayState() {
  if (appMode === 'online') {
    if (online.room) return online.room.game;
    const localName = getOnlineDisplayName() || 'Player 1';
    return {
      mode: 'online',
      targetWins: engine ? engine.targetWins : 3,
      players: [
        { id: 0, name: localName, score: 0 },
        { id: 1, name: 'Opponent', score: 0 },
      ],
      roundNumber: 1,
      startingPlayerIndex: 0,
      currentPlayerIndex: 0,
      fragment: '',
      fragmentIsWord: false,
      moves: [],
      status: 'lobby',
      outcome: null,
      roundHistory: [],
    };
  }
  return engine ? engine.getState() : null;
}

function renderOnlinePanel() {
  if (appMode !== 'online') {
    dom.onlinePanel.hidden = true;
    return;
  }

  dom.onlinePanel.hidden = false;
  dom.onlineAlert.hidden = !online.error;
  dom.onlineAlert.textContent = online.error;

  const inRoom = Boolean(online.room);
  dom.onlineLobby.hidden = inRoom;
  dom.onlineRoomBar.hidden = !inRoom;

  if (!inRoom) {
    dom.createRoomBtn.disabled = online.connecting;
    dom.createRoomBtn.textContent = online.connecting ? 'Connecting…' : 'Create Room';
    return;
  }

  const room = online.room;
  dom.roomCodeBadge.textContent = `ROOM ${room.code}`;

  dom.seatBadge.className = 'seat-badge';
  if (online.seatIndex === 0) {
    dom.seatBadge.classList.add('seat-0');
    dom.seatBadge.textContent = 'You: Player 1';
  } else if (online.seatIndex === 1) {
    dom.seatBadge.classList.add('seat-1');
    dom.seatBadge.textContent = 'You: Player 2';
  } else {
    dom.seatBadge.textContent = 'Spectating';
  }

  dom.presenceDot.className = 'presence-dot';
  const bothClaimed = room.ready;
  const bothConnected = room.seats[0].connected && room.seats[1].connected;
  const specSuffix = room.spectatorCount > 0 ? ` · ${room.spectatorCount} watching` : '';

  if (!online.connected) {
    dom.presenceDot.classList.add('is-offline');
    dom.presenceText.textContent = 'Reconnecting…';
  } else if (!bothClaimed) {
    dom.presenceText.textContent = `Waiting for opponent to join…${specSuffix}`;
  } else if (bothConnected) {
    dom.presenceDot.classList.add('is-ready');
    dom.presenceText.textContent = `Both players connected${specSuffix}`;
  } else {
    dom.presenceText.textContent = `Opponent disconnected — waiting to reconnect…${specSuffix}`;
  }
}

function renderScorePips(container, score, targetWins) {
  container.innerHTML = '';
  if (targetWins <= 0 || targetWins > 7) return;
  for (let i = 0; i < targetWins; i++) {
    const pip = document.createElement('span');
    pip.className = i < score ? 'pip is-filled' : 'pip';
    container.appendChild(pip);
  }
}

function renderTiles(state) {
  dom.tileStage.innerHTML = '';

  if (appMode === 'online' && !online.room) {
    const prompt = document.createElement('div');
    prompt.className = 'empty-prompt';
    prompt.textContent = 'Create a room above or enter a room code to play live across two browsers.';
    dom.tileStage.appendChild(prompt);
    return;
  }

  if (appMode === 'online' && online.room && !online.room.ready) {
    const box = document.createElement('div');
    box.className = 'waiting-invite-box';

    const msg = document.createElement('div');
    msg.className = 'empty-prompt';
    msg.textContent = 'Share this invite link with Player 2 to start the match:';

    const urlEl = document.createElement('div');
    urlEl.className = 'waiting-invite-url';
    urlEl.textContent = getInviteUrl(online.room.code);

    const copyBtn = document.createElement('button');
    copyBtn.type = 'button';
    copyBtn.className = 'primary-btn btn-sm';
    copyBtn.textContent = 'Copy Invite Link';
    copyBtn.addEventListener('click', () => copyInviteLink(copyBtn));

    box.append(msg, urlEl, copyBtn);
    dom.tileStage.appendChild(box);
    return;
  }

  if (state.moves.length === 0 && state.status === 'playing') {
    const activePlayer = state.players[state.currentPlayerIndex];
    const prompt = document.createElement('div');
    prompt.className = 'empty-prompt';

    const cursor = document.createElement('div');
    cursor.className = `cursor-tile owner-${state.currentPlayerIndex}`;
    cursor.textContent = '?';
    cursor.setAttribute('aria-hidden', 'true');

    const text = document.createElement('span');
    if (appMode === 'online' && online.seatIndex !== state.currentPlayerIndex) {
      text.textContent = `Waiting for ${activePlayer.name} to play the first letter…`;
    } else {
      text.textContent = `${activePlayer.name}, type or tap any letter A–Z to start the word.`;
    }

    prompt.append(cursor, text);
    dom.tileStage.appendChild(prompt);
    return;
  }

  const lastIdx = state.moves.length - 1;
  const lostByLetter =
    state.outcome &&
    (state.outcome.reason === LOSS_REASON.FINISHED || state.outcome.reason === LOSS_REASON.IMPOSSIBLE);

  state.moves.forEach((move, idx) => {
    const tile = document.createElement('div');
    const isLosingTile = lostByLetter && idx === lastIdx;
    tile.className = `letter-tile owner-${move.playerIndex}${isLosingTile ? ' is-losing' : ''}`;

    const charEl = document.createElement('span');
    charEl.className = 'tile-char';
    charEl.textContent = move.letter.toUpperCase();

    const ownerEl = document.createElement('span');
    ownerEl.className = 'tile-owner';
    ownerEl.textContent = `P${move.playerIndex + 1}`;

    tile.append(charEl, ownerEl);
    dom.tileStage.appendChild(tile);
  });

  if (state.status === 'playing') {
    const cursor = document.createElement('div');
    cursor.className = `cursor-tile owner-${state.currentPlayerIndex}`;
    cursor.textContent = '_';
    cursor.setAttribute('aria-hidden', 'true');
    dom.tileStage.appendChild(cursor);
  }
}

function renderOutcome(state) {
  const o = state.outcome;
  if (!o) {
    dom.outcomePanel.hidden = true;
    return;
  }

  dom.outcomePanel.hidden = false;
  const upperFinal = o.finalFragment.toUpperCase();
  const upperPrev = o.previousFragment.toUpperCase();

  if (o.reason === LOSS_REASON.FINISHED) {
    dom.outcomeKicker.textContent = 'Dead End · Word Finished';
    dom.outcomeTitle.textContent = `${o.loserName} loses — "${upperFinal}" is complete!`;
    dom.outcomeDetail.textContent = `"${upperFinal}" is a real English word with no more possible letters left to add.`;
  } else if (o.reason === LOSS_REASON.IMPOSSIBLE) {
    dom.outcomeKicker.textContent = 'Impossible Word';
    dom.outcomeTitle.textContent = `${o.loserName} loses — "${upperFinal}" can't form a word!`;
    dom.outcomeDetail.textContent = `No real English word begins with "${upperFinal}".`;
  } else if (o.reason === LOSS_REASON.TIMEOUT) {
    dom.outcomeKicker.textContent = 'Time Expired';
    dom.outcomeTitle.textContent = `${o.loserName} ran out of time!`;
    dom.outcomeDetail.textContent = upperPrev
      ? `Timer hit zero on "${upperPrev}".`
      : 'Timer hit zero before playing a letter.';
  } else {
    dom.outcomeKicker.textContent = 'Round Conceded';
    dom.outcomeTitle.textContent = `${o.loserName} gave up the round!`;
    dom.outcomeDetail.textContent = upperPrev
      ? `Conceded while facing "${upperPrev}".`
      : 'Conceded before playing a letter.';
  }

  const isSpectator = appMode === 'online' && online.seatIndex === null;
  dom.nextRoundBtn.hidden = isSpectator;

  if (state.status === 'match_over') {
    dom.winnerBadge.textContent = `Match Winner: ${o.winnerName}`;
    dom.nextRoundBtn.textContent = 'Play New Match ↵';
  } else {
    dom.winnerBadge.textContent = `${o.winnerName} wins Round ${o.roundNumber}`;
    dom.nextRoundBtn.textContent = `Start Round ${o.roundNumber + 1} ↵`;
  }

  dom.analysisChips.innerHTML = '';
  const { safeMoves, trapMoves } = o.analysis;

  if (!o.previousFragment) {
    dom.analysisBox.hidden = true;
    return;
  }

  dom.analysisBox.hidden = false;
  if (safeMoves.length === 0 && trapMoves.length > 0) {
    dom.analysisHeading.textContent = `Forced trap! From "${upperPrev}", every valid letter finished a word:`;
  } else if (safeMoves.length > 0) {
    dom.analysisHeading.textContent = `From "${upperPrev}", safe moves to keep the word alive:`;
  } else {
    dom.analysisHeading.textContent = `No continuations existed from "${upperPrev}".`;
  }

  for (const m of safeMoves.slice(0, 8)) {
    const chip = document.createElement('span');
    chip.className = 'move-chip is-safe';
    const letterEl = document.createElement('span');
    letterEl.className = 'chip-letter';
    letterEl.textContent = `+${m.letter.toUpperCase()}`;
    const wordEl = document.createElement('span');
    wordEl.className = 'chip-word';
    wordEl.textContent = m.sampleWord;
    chip.append(letterEl, wordEl);
    dom.analysisChips.appendChild(chip);
  }

  for (const t of trapMoves.slice(0, 4)) {
    const chip = document.createElement('span');
    chip.className = 'move-chip is-trap';
    const letterEl = document.createElement('span');
    letterEl.className = 'chip-letter';
    letterEl.textContent = `+${t.letter.toUpperCase()}`;
    const wordEl = document.createElement('span');
    wordEl.className = 'chip-word';
    wordEl.textContent = `${t.word} (dead end)`;
    chip.append(letterEl, wordEl);
    dom.analysisChips.appendChild(chip);
  }
}

function renderHistory(state) {
  if (state.roundHistory.length === 0) {
    dom.historyCard.hidden = true;
    return;
  }

  dom.historyCard.hidden = false;
  const count = state.roundHistory.length;
  dom.historyCount.textContent = `${count} ${count === 1 ? 'round' : 'rounds'}`;
  dom.historyList.innerHTML = '';

  const reasonLabels = {
    [LOSS_REASON.FINISHED]: 'Word finished (dead end)',
    [LOSS_REASON.IMPOSSIBLE]: 'Impossible word',
    [LOSS_REASON.RESIGNED]: 'Gave up',
    [LOSS_REASON.TIMEOUT]: 'Timed out',
  };

  for (const entry of state.roundHistory.slice(0, 8)) {
    const li = document.createElement('li');
    li.className = 'history-item';

    const left = document.createElement('div');
    const wordSpan = document.createElement('span');
    wordSpan.className = 'history-word';
    wordSpan.textContent = entry.finalFragment ? entry.finalFragment.toUpperCase() : '—';

    const reasonSpan = document.createElement('span');
    reasonSpan.className = 'history-reason';
    reasonSpan.textContent = ` · R${entry.roundNumber} · ${reasonLabels[entry.reason] || entry.reason}`;

    left.append(wordSpan, reasonSpan);

    const right = document.createElement('span');
    right.className = `history-winner w${entry.winnerIndex}`;
    right.textContent = `${entry.winnerName} won`;

    li.append(left, right);
    dom.historyList.appendChild(li);
  }
}

function render() {
  renderOnlinePanel();

  // Mode segmented buttons
  dom.modePvpBtn.classList.toggle('is-active', appMode === 'pvp');
  dom.modePvpBtn.setAttribute('aria-pressed', String(appMode === 'pvp'));
  dom.modeOnlineBtn.classList.toggle('is-active', appMode === 'online');
  dom.modeOnlineBtn.setAttribute('aria-pressed', String(appMode === 'online'));
  dom.modeBotBtn.classList.toggle('is-active', appMode === 'bot');
  dom.modeBotBtn.setAttribute('aria-pressed', String(appMode === 'bot'));

  const state = getDisplayState();
  if (!state) return;

  const onlineReady = appMode !== 'online' || Boolean(online.room && online.room.ready);

  // Player cards
  state.players.forEach((p, idx) => {
    const isMe = appMode === 'online' && online.room && online.seatIndex === idx;
    dom.playerNames[idx].textContent = isMe ? `${p.name} (You)` : p.name;
    dom.scoreNums[idx].textContent = String(p.score);
    renderScorePips(dom.scorePips[idx], p.score, state.targetWins);

    const active = onlineReady && state.status === 'playing' && state.currentPlayerIndex === idx;
    dom.playerCards[idx].classList.toggle('is-active', active);
    dom.turnPills[idx].textContent = appMode === 'online' ? (isMe ? 'Your Turn' : 'Playing') : 'Your Turn';
  });

  // Round header
  dom.roundLabel.textContent = `Round ${state.roundNumber}`;
  dom.matchGoalLabel.textContent =
    state.targetWins === 0
      ? 'Endless Match'
      : state.targetWins === 1
        ? 'Single Round'
        : `First to ${state.targetWins}`;

  // Turn callout
  dom.calloutDot.className = 'callout-dot';
  if (appMode === 'online' && !online.room) {
    dom.turnCalloutText.textContent = 'Online Room — create or join to start';
  } else if (appMode === 'online' && !online.room.ready) {
    dom.turnCalloutText.textContent = 'Waiting for Player 2 to join…';
  } else if (state.status === 'playing') {
    const active = state.players[state.currentPlayerIndex];
    if (state.currentPlayerIndex === 1) dom.calloutDot.classList.add('p2');
    if (appMode === 'online') {
      if (online.seatIndex === state.currentPlayerIndex) {
        dom.turnCalloutText.textContent = 'Your turn — add one letter';
      } else if (online.seatIndex === null) {
        dom.turnCalloutText.textContent = `Watching — ${active.name}'s turn`;
      } else {
        dom.turnCalloutText.textContent = `Waiting for ${active.name}'s letter…`;
      }
    } else {
      dom.turnCalloutText.textContent = isBotTurn(state)
        ? `${active.name} is thinking…`
        : `${active.name}'s turn — add one letter`;
    }
  } else {
    dom.calloutDot.classList.add('ended');
    dom.turnCalloutText.textContent =
      state.status === 'match_over'
        ? `Match complete — ${state.outcome.winnerName} wins!`
        : `Round ${state.roundNumber} complete`;
  }

  // Controls state
  const canType = canHumanInputLetter();
  for (const btn of keyButtons.values()) {
    btn.disabled = !canType;
  }
  dom.resignBtn.disabled = !canType || state.moves.length === 0;
  dom.restartBtn.disabled = appMode === 'online' && (!online.room || online.seatIndex === null);

  // Keyboard hint
  if (appMode === 'online') {
    dom.keyboardHint.innerHTML =
      'Live multiplayer synced over WebSockets · Type <strong>A–Z</strong> when it is your turn';
  } else {
    dom.keyboardHint.innerHTML =
      'Type <strong>A–Z</strong> on your keyboard or tap a letter above · Press <strong>Enter</strong> for next round';
  }

  // Tiles
  renderTiles(state);

  // Live status pill
  dom.statusPill.className = 'status-pill';
  if (appMode === 'online' && (!online.room || !online.room.ready)) {
    dom.statusPill.textContent = online.room
      ? `Room ${online.room.code} ready — waiting for Player 2`
      : 'Create a room or join with a 6-character code';
  } else if (state.status !== 'playing') {
    dom.statusPill.classList.add('is-loss');
    dom.statusPill.textContent =
      state.outcome.reason === LOSS_REASON.FINISHED
        ? `No more letters can extend "${state.fragment.toUpperCase()}"`
        : state.outcome.reason === LOSS_REASON.IMPOSSIBLE
          ? `"${state.fragment.toUpperCase()}" does not begin any dictionary word`
          : `Round ended`;
  } else if (state.fragment.length === 0) {
    dom.statusPill.textContent = 'Ready — add any letter A–Z to start';
  } else if (state.fragmentIsWord) {
    dom.statusPill.classList.add('is-real-word');
    dom.statusPill.textContent = `✓ "${state.fragment.toUpperCase()}" is a real word — still extendable! Keep building.`;
  } else {
    const n = state.fragment.length;
    dom.statusPill.textContent = `Valid prefix (${n} ${n === 1 ? 'letter' : 'letters'}) — keep building`;
  }

  renderOutcome(state);
  renderHistory(state);
}

/* =========================
 * Theme & Modals
 * ========================= */

function applyTheme(theme) {
  document.documentElement.dataset.theme = theme;
  dom.themeBtn.textContent = theme === 'dark' ? 'Light' : 'Dark';
  storageSet(window.localStorage, 'last-letter-theme', theme);
}

function initTheme() {
  const saved = storageGet(window.localStorage, 'last-letter-theme');
  const prefersDark = window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches;
  applyTheme(saved || (prefersDark ? 'dark' : 'light'));
}

function setupModalDismiss(dialog) {
  dialog.addEventListener('click', (e) => {
    if (e.target === dialog) dialog.close();
  });
  dialog.querySelectorAll('[data-close-dialog]').forEach((btn) => {
    btn.addEventListener('click', () => dialog.close());
  });
}

function syncSettingsFormFromEngine() {
  const state = getDisplayState();
  if (!state) return;
  dom.inputP1.value = state.players[0].name;
  dom.inputP2.value = state.players[1].name;
  dom.selectTargetWins.value = String(state.targetWins);
  dom.selectTimer.value = String(turnSeconds);
  dom.selectBotDiff.value = engine ? engine.botDifficulty : 'casual';
  dom.checkSound.checked = soundEnabled;
}

function switchMode(nextMode) {
  if (appMode === nextMode) return;
  clearTimers();

  if (appMode === 'online' && nextMode !== 'online') {
    leaveOnlineRoom(true);
  }

  appMode = nextMode;

  if (nextMode === 'pvp' && engine) {
    const p2Name = engine.players[1].name === 'Word Bot' ? 'Player 2' : engine.players[1].name;
    engine.resetMatch({ mode: 'pvp', player2Name: p2Name });
    resetTurnTimer();
  } else if (nextMode === 'bot' && engine) {
    const p2Name = engine.players[1].name === 'Player 2' ? 'Word Bot' : engine.players[1].name;
    engine.resetMatch({ mode: 'bot', player2Name: p2Name });
    resetTurnTimer();
    scheduleBotIfNeeded();
  } else if (nextMode === 'online') {
    dom.timerBadge.hidden = true;
  }

  render();
}

function bindEvents() {
  dom.modePvpBtn.addEventListener('click', () => switchMode('pvp'));
  dom.modeOnlineBtn.addEventListener('click', () => switchMode('online'));
  dom.modeBotBtn.addEventListener('click', () => switchMode('bot'));

  dom.createRoomBtn.addEventListener('click', () => createOnlineRoom());
  dom.joinRoomForm.addEventListener('submit', (e) => {
    e.preventDefault();
    joinOnlineRoom(dom.joinCodeInput.value);
  });
  dom.copyInviteBtn.addEventListener('click', () => copyInviteLink(dom.copyInviteBtn));
  dom.leaveRoomBtn.addEventListener('click', () => leaveOnlineRoom(false));

  dom.rulesBtn.addEventListener('click', () => dom.rulesDialog.showModal());

  dom.settingsBtn.addEventListener('click', () => {
    syncSettingsFormFromEngine();
    dom.settingsDialog.showModal();
  });

  dom.themeBtn.addEventListener('click', () => {
    const next = document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark';
    applyTheme(next);
  });

  dom.resignBtn.addEventListener('click', () => {
    if (appMode === 'online') {
      if (!canHumanInputLetter()) return;
      wsSend({ type: 'concede' });
      return;
    }
    if (!engine || engine.status !== 'playing') return;
    clearTimers();
    const res = engine.concedeRound(LOSS_REASON.RESIGNED);
    if (res.accepted) {
      playLossSound();
      render();
    }
  });

  dom.restartBtn.addEventListener('click', () => {
    if (appMode === 'online') {
      if (!online.room || online.seatIndex === null) return;
      wsSend({ type: 'reset_match' });
      return;
    }
    if (!engine) return;
    clearTimers();
    engine.resetMatch();
    resetTurnTimer();
    render();
    scheduleBotIfNeeded();
  });

  dom.nextRoundBtn.addEventListener('click', () => {
    if (appMode === 'online') {
      if (!online.room || online.seatIndex === null) return;
      wsSend({ type: 'next_round' });
      return;
    }
    if (!engine || engine.status === 'playing') return;
    clearTimers();
    engine.startNextRound();
    resetTurnTimer();
    render();
    scheduleBotIfNeeded();
  });

  dom.settingsForm.addEventListener('submit', (e) => {
    e.preventDefault();
    const newTargetWins = Number(dom.selectTargetWins.value);
    const newTimer = Number(dom.selectTimer.value);
    const newBotDiff = dom.selectBotDiff.value;
    const p1 = dom.inputP1.value.trim() || 'Player 1';
    const p2 = dom.inputP2.value.trim() || (appMode === 'bot' ? 'Word Bot' : 'Player 2');

    soundEnabled = dom.checkSound.checked;
    turnSeconds = newTimer;

    if (appMode === 'online' && online.room && online.seatIndex !== null) {
      const myNewName = online.seatIndex === 0 ? p1 : p2;
      dom.onlineNameInput.value = myNewName;
      storageSet(window.localStorage, 'last-letter-online-name', myNewName);
      wsSend({ type: 'update_name', playerName: myNewName });
      if (newTargetWins !== online.room.game.targetWins) {
        wsSend({ type: 'reset_match', targetWins: newTargetWins });
      }
      dom.settingsDialog.close();
      return;
    }

    if (engine) {
      const targetChanged = newTargetWins !== engine.targetWins;
      if (targetChanged) {
        clearTimers();
        engine.resetMatch({
          player1Name: p1,
          player2Name: p2,
          targetWins: newTargetWins,
          botDifficulty: newBotDiff,
        });
      } else {
        engine.setPlayerNames(p1, p2);
        engine.botDifficulty = newBotDiff;
      }
    }

    dom.settingsDialog.close();
    resetTurnTimer();
    render();
    scheduleBotIfNeeded();
  });

  // Physical keyboard input
  window.addEventListener('keydown', (e) => {
    if (e.metaKey || e.ctrlKey || e.altKey) return;
    if (dom.rulesDialog.open || dom.settingsDialog.open) return;

    const tag = document.activeElement?.tagName;
    if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return;

    const state = getDisplayState();
    if (e.key === 'Enter' && state && (state.status === 'round_over' || state.status === 'match_over')) {
      if (appMode === 'online' && online.seatIndex === null) return;
      e.preventDefault();
      dom.nextRoundBtn.click();
      return;
    }

    if (/^[a-zA-Z]$/.test(e.key)) {
      e.preventDefault();
      handleLetterInput(e.key.toLowerCase());
    }
  });

  setupModalDismiss(dom.rulesDialog);
  setupModalDismiss(dom.settingsDialog);
}

async function init() {
  initTheme();
  buildKeyboard();
  bindEvents();

  const savedOnlineName = storageGet(window.localStorage, 'last-letter-online-name');
  if (savedOnlineName) {
    dom.onlineNameInput.value = savedOnlineName;
  }

  const params = new URLSearchParams(window.location.search);
  const roomParam = params.get('room');
  const demoWord = params.get('demo');

  try {
    const res = await fetch('./data/dictionary.txt');
    if (!res.ok) {
      throw new Error(`HTTP ${res.status}`);
    }
    const text = await res.text();
    dictionary = WordDictionary.fromFrontCoded(text);
    engine = new GameEngine(dictionary, { mode: 'pvp', targetWins: 3 });

    dom.dictMeta.textContent = `${dictionary.size.toLocaleString()} English words loaded`;

    if (roomParam && /^[a-zA-Z0-9]{4,12}$/.test(roomParam.trim())) {
      appMode = 'online';
      dom.joinCodeInput.value = roomParam.trim().toUpperCase();
      render();
      joinOnlineRoom(roomParam.trim());
      return;
    }

    if (demoWord && /^[a-zA-Z]{1,18}$/.test(demoWord)) {
      for (const ch of demoWord.toLowerCase()) {
        if (engine.status !== 'playing') break;
        engine.playLetter(ch);
      }
    }

    resetTurnTimer();
    render();
  } catch (err) {
    dom.turnCalloutText.textContent = 'Could not load word dictionary.';
    dom.statusPill.className = 'status-pill is-loss';
    dom.statusPill.textContent = `Error loading ./data/dictionary.txt (${err.message})`;
  }
}

init();

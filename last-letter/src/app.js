import { WordDictionary } from './dictionary.js';
import { GameEngine, LOSS_REASON } from './gameEngine.js';
import { chooseBotMove } from './bot.js';

const KEYBOARD_ROWS = ['qwertyuiop', 'asdfghjkl', 'zxcvbnm'];

const dom = {
  modePvpBtn: document.getElementById('modePvpBtn'),
  modeBotBtn: document.getElementById('modeBotBtn'),
  rulesBtn: document.getElementById('rulesBtn'),
  settingsBtn: document.getElementById('settingsBtn'),
  themeBtn: document.getElementById('themeBtn'),

  playerCards: [document.getElementById('playerCard0'), document.getElementById('playerCard1')],
  playerNames: [document.getElementById('playerName0'), document.getElementById('playerName1')],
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
let turnSeconds = 0;
let remainingSeconds = 0;
let timerInterval = null;
let botTimeout = null;
let soundEnabled = true;
let audioCtx = null;

const keyButtons = new Map();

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
  if (!engine || engine.status !== 'playing' || turnSeconds <= 0) {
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

function isBotTurn(state) {
  return state.mode === 'bot' && state.status === 'playing' && state.currentPlayerIndex === 1;
}

function scheduleBotIfNeeded() {
  if (botTimeout) {
    clearTimeout(botTimeout);
    botTimeout = null;
  }
  if (!engine) return;
  const state = engine.getState();
  if (!isBotTurn(state)) return;

  botTimeout = setTimeout(() => {
    botTimeout = null;
    if (!engine || engine.status !== 'playing' || engine.currentPlayerIndex !== 1) return;
    const { letter } = chooseBotMove(dictionary, engine.fragment, engine.botDifficulty);
    executeMove(letter);
  }, 520);
}

function handleLetterInput(letter) {
  if (!engine || engine.status !== 'playing') return;
  if (isBotTurn(engine.getState())) return;
  executeMove(letter);
}

function executeMove(letter) {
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

  if (state.moves.length === 0 && state.status === 'playing') {
    const activePlayer = state.players[state.currentPlayerIndex];
    const prompt = document.createElement('div');
    prompt.className = 'empty-prompt';

    const cursor = document.createElement('div');
    cursor.className = `cursor-tile owner-${state.currentPlayerIndex}`;
    cursor.textContent = '?';
    cursor.setAttribute('aria-hidden', 'true');

    const text = document.createElement('span');
    text.textContent = `${activePlayer.name}, type or tap any letter A–Z to start the word.`;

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

  if (state.status === 'match_over') {
    dom.winnerBadge.textContent = `Match Winner: ${o.winnerName}`;
    dom.nextRoundBtn.textContent = 'Play New Match ↵';
  } else {
    dom.winnerBadge.textContent = `${o.winnerName} wins Round ${o.roundNumber}`;
    dom.nextRoundBtn.textContent = `Start Round ${o.roundNumber + 1} ↵`;
  }

  // Analysis chips showing safe continuations & dead-end traps from previousFragment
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
  if (!engine) return;
  const state = engine.getState();

  // Mode segmented buttons
  dom.modePvpBtn.classList.toggle('is-active', state.mode === 'pvp');
  dom.modePvpBtn.setAttribute('aria-pressed', String(state.mode === 'pvp'));
  dom.modeBotBtn.classList.toggle('is-active', state.mode === 'bot');
  dom.modeBotBtn.setAttribute('aria-pressed', String(state.mode === 'bot'));

  // Player cards
  state.players.forEach((p, idx) => {
    dom.playerNames[idx].textContent = p.name;
    dom.scoreNums[idx].textContent = String(p.score);
    renderScorePips(dom.scorePips[idx], p.score, state.targetWins);
    const active = state.status === 'playing' && state.currentPlayerIndex === idx;
    dom.playerCards[idx].classList.toggle('is-active', active);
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
  if (state.status === 'playing') {
    const active = state.players[state.currentPlayerIndex];
    if (state.currentPlayerIndex === 1) dom.calloutDot.classList.add('p2');
    dom.turnCalloutText.textContent = isBotTurn(state)
      ? `${active.name} is thinking…`
      : `${active.name}'s turn — add one letter`;
  } else {
    dom.calloutDot.classList.add('ended');
    dom.turnCalloutText.textContent =
      state.status === 'match_over'
        ? `Match complete — ${state.outcome.winnerName} wins!`
        : `Round ${state.roundNumber} complete`;
  }

  // Controls state
  const disableKeys = state.status !== 'playing' || isBotTurn(state);
  for (const btn of keyButtons.values()) {
    btn.disabled = disableKeys;
  }
  dom.resignBtn.disabled = disableKeys || state.moves.length === 0;

  // Tiles
  renderTiles(state);

  // Live status pill
  dom.statusPill.className = 'status-pill';
  if (state.status !== 'playing') {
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
    dom.statusPill.textContent = `Valid prefix (${state.fragment.length} letters) — keep building`;
  }

  // Outcome & history
  renderOutcome(state);
  renderHistory(state);
}

function applyTheme(theme) {
  document.documentElement.dataset.theme = theme;
  dom.themeBtn.textContent = theme === 'dark' ? 'Light' : 'Dark';
  try {
    localStorage.setItem('last-letter-theme', theme);
  } catch {
    // Ignore storage quota errors
  }
}

function initTheme() {
  let saved = null;
  try {
    saved = localStorage.getItem('last-letter-theme');
  } catch {
    saved = null;
  }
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
  if (!engine) return;
  const state = engine.getState();
  dom.inputP1.value = state.players[0].name;
  dom.inputP2.value = state.players[1].name;
  dom.selectTargetWins.value = String(state.targetWins);
  dom.selectTimer.value = String(turnSeconds);
  dom.selectBotDiff.value = state.botDifficulty;
  dom.checkSound.checked = soundEnabled;
}

function bindEvents() {
  dom.modePvpBtn.addEventListener('click', () => {
    if (!engine || engine.mode === 'pvp') return;
    clearTimers();
    const p2Name = engine.players[1].name === 'Word Bot' ? 'Player 2' : engine.players[1].name;
    engine.resetMatch({ mode: 'pvp', player2Name: p2Name });
    resetTurnTimer();
    render();
  });

  dom.modeBotBtn.addEventListener('click', () => {
    if (!engine || engine.mode === 'bot') return;
    clearTimers();
    const p2Name = engine.players[1].name === 'Player 2' ? 'Word Bot' : engine.players[1].name;
    engine.resetMatch({ mode: 'bot', player2Name: p2Name });
    resetTurnTimer();
    render();
    scheduleBotIfNeeded();
  });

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
    if (!engine || engine.status !== 'playing') return;
    clearTimers();
    const res = engine.concedeRound(LOSS_REASON.RESIGNED);
    if (res.accepted) {
      playLossSound();
      render();
    }
  });

  dom.restartBtn.addEventListener('click', () => {
    if (!engine) return;
    clearTimers();
    engine.resetMatch();
    resetTurnTimer();
    render();
    scheduleBotIfNeeded();
  });

  dom.nextRoundBtn.addEventListener('click', () => {
    if (!engine || engine.status === 'playing') return;
    clearTimers();
    engine.startNextRound();
    resetTurnTimer();
    render();
    scheduleBotIfNeeded();
  });

  dom.settingsForm.addEventListener('submit', (e) => {
    e.preventDefault();
    if (!engine) return;

    const newTargetWins = Number(dom.selectTargetWins.value);
    const newTimer = Number(dom.selectTimer.value);
    const newBotDiff = dom.selectBotDiff.value;
    const p1 = dom.inputP1.value.trim() || 'Player 1';
    const p2 = dom.inputP2.value.trim() || (engine.mode === 'bot' ? 'Word Bot' : 'Player 2');

    soundEnabled = dom.checkSound.checked;
    turnSeconds = newTimer;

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

    if (e.key === 'Enter' && engine && engine.status !== 'playing') {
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

  try {
    const res = await fetch('./data/dictionary.txt');
    if (!res.ok) {
      throw new Error(`HTTP ${res.status}`);
    }
    const text = await res.text();
    dictionary = WordDictionary.fromFrontCoded(text);
    engine = new GameEngine(dictionary, { mode: 'pvp', targetWins: 3 });

    dom.dictMeta.textContent = `${dictionary.size.toLocaleString()} English words loaded`;

    // Optional demo state via query params (e.g. ?demo=star) for deterministic visual inspection
    const params = new URLSearchParams(window.location.search);
    const demoWord = params.get('demo');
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

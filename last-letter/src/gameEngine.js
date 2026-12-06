/**
 * Core state machine for Last Letter (Dead-End Word Spelling Game).
 *
 * Rules:
 * 1. Two players alternate appending one letter (A-Z) to the current word fragment.
 * 2. If adding a letter makes it impossible to form any real dictionary word -> current player LOSES.
 * 3. If adding a letter finishes a word with NO possible letters left to continue -> current player LOSES.
 * 4. If the fragment is a real word that STILL has valid continuations -> play continues.
 */

export const LOSS_REASON = Object.freeze({
  FINISHED: 'finished',
  IMPOSSIBLE: 'impossible',
  RESIGNED: 'resigned',
  TIMEOUT: 'timeout',
});

export class GameEngine {
  /**
   * @param {import('./dictionary.js').WordDictionary} dictionary
   * @param {object} [options]
   * @param {string} [options.player1Name]
   * @param {string} [options.player2Name]
   * @param {'pvp' | 'bot'} [options.mode]
   * @param {'casual' | 'sharp'} [options.botDifficulty]
   * @param {number} [options.targetWins] - 0 means endless; 1/3/5 means first to N wins.
   */
  constructor(dictionary, options = {}) {
    if (!dictionary) {
      throw new Error('GameEngine requires a WordDictionary instance.');
    }
    this.dictionary = dictionary;
    this.mode = options.mode === 'bot' ? 'bot' : 'pvp';
    this.botDifficulty = options.botDifficulty === 'sharp' ? 'sharp' : 'casual';
    this.targetWins = typeof options.targetWins === 'number' ? options.targetWins : 3;

    this.players = [
      { id: 0, name: (options.player1Name || 'Player 1').trim() || 'Player 1', score: 0 },
      {
        id: 1,
        name:
          (options.player2Name || (this.mode === 'bot' ? 'Word Bot' : 'Player 2')).trim() ||
          (this.mode === 'bot' ? 'Word Bot' : 'Player 2'),
        score: 0,
      },
    ];

    this.roundNumber = 1;
    this.startingPlayerIndex = 0;
    this.currentPlayerIndex = 0;
    this.fragment = '';
    this.fragmentIsWord = false;
    this.moves = [];
    this.status = 'playing'; // 'playing' | 'round_over' | 'match_over'
    this.outcome = null;
    this.roundHistory = [];
  }

  /**
   * Return an immutable snapshot of game state for UI rendering.
   */
  getState() {
    return {
      mode: this.mode,
      botDifficulty: this.botDifficulty,
      targetWins: this.targetWins,
      players: this.players.map((p) => ({ ...p })),
      roundNumber: this.roundNumber,
      startingPlayerIndex: this.startingPlayerIndex,
      currentPlayerIndex: this.currentPlayerIndex,
      fragment: this.fragment,
      fragmentIsWord: this.fragmentIsWord,
      moves: this.moves.map((m) => ({ ...m })),
      status: this.status,
      outcome: this.outcome ? structuredClone(this.outcome) : null,
      roundHistory: this.roundHistory.map((r) => ({ ...r })),
    };
  }

  /**
   * Append one letter for the active player.
   * @param {string} rawLetter
   * @returns {{ accepted: boolean, error?: string, status: string, move?: object, outcome?: object }}
   */
  playLetter(rawLetter) {
    if (this.status !== 'playing') {
      return { accepted: false, error: 'Round is already over.', status: this.status };
    }

    const letter = String(rawLetter || '').trim().toLowerCase();
    if (!/^[a-z]$/.test(letter)) {
      return { accepted: false, error: 'Enter a single letter from A to Z.', status: this.status };
    }

    const playerIndex = this.currentPlayerIndex;
    const previousFragment = this.fragment;
    const nextFragment = previousFragment + letter;
    const ev = this.dictionary.evaluate(nextFragment);

    const move = {
      letter,
      playerIndex,
      prefixAfter: nextFragment,
      isRealWord: ev.isWord,
      hasExtensions: ev.hasExtensions,
      existsPrefix: ev.existsPrefix,
    };

    this.moves.push(move);
    this.fragment = nextFragment;
    this.fragmentIsWord = ev.isWord;

    if (!ev.existsPrefix) {
      const outcome = this._concludeRound(playerIndex, LOSS_REASON.IMPOSSIBLE, previousFragment, nextFragment, letter);
      return { accepted: true, status: this.status, move, outcome };
    }

    if (!ev.hasExtensions) {
      // Exact rule: finished a real word and no more possible letters exist to continue.
      const outcome = this._concludeRound(playerIndex, LOSS_REASON.FINISHED, previousFragment, nextFragment, letter);
      return { accepted: true, status: this.status, move, outcome };
    }

    // Valid continuation: alternate turn to the other player.
    this.currentPlayerIndex = 1 - playerIndex;
    return { accepted: true, status: this.status, move };
  }

  /**
   * Active player concedes the current round (e.g., cannot think of a valid letter).
   * @param {'resigned' | 'timeout'} [reason]
   */
  concedeRound(reason = LOSS_REASON.RESIGNED) {
    if (this.status !== 'playing') {
      return { accepted: false, error: 'Round is already over.', status: this.status };
    }
    const loserIndex = this.currentPlayerIndex;
    const outcome = this._concludeRound(loserIndex, reason, this.fragment, this.fragment, null);
    return { accepted: true, status: this.status, outcome };
  }

  /**
   * Start the next round in the match, alternating who goes first.
   */
  startNextRound() {
    if (this.status === 'match_over') {
      return this.resetMatch();
    }
    this.roundNumber += 1;
    this.startingPlayerIndex = 1 - this.startingPlayerIndex;
    this.currentPlayerIndex = this.startingPlayerIndex;
    this.fragment = '';
    this.fragmentIsWord = false;
    this.moves = [];
    this.status = 'playing';
    this.outcome = null;
    return this.getState();
  }

  /**
   * Reset scores, history, and start a fresh match (optionally updating settings).
   * @param {object} [newOptions]
   */
  resetMatch(newOptions = {}) {
    if (newOptions.mode === 'pvp' || newOptions.mode === 'bot') {
      this.mode = newOptions.mode;
    }
    if (newOptions.botDifficulty === 'casual' || newOptions.botDifficulty === 'sharp') {
      this.botDifficulty = newOptions.botDifficulty;
    }
    if (typeof newOptions.targetWins === 'number') {
      this.targetWins = newOptions.targetWins;
    }
    if (typeof newOptions.player1Name === 'string' && newOptions.player1Name.trim()) {
      this.players[0].name = newOptions.player1Name.trim().slice(0, 20);
    }
    if (typeof newOptions.player2Name === 'string' && newOptions.player2Name.trim()) {
      this.players[1].name = newOptions.player2Name.trim().slice(0, 20);
    }

    this.players[0].score = 0;
    this.players[1].score = 0;
    this.roundNumber = 1;
    this.startingPlayerIndex = 0;
    this.currentPlayerIndex = 0;
    this.fragment = '';
    this.fragmentIsWord = false;
    this.moves = [];
    this.status = 'playing';
    this.outcome = null;
    this.roundHistory = [];
    return this.getState();
  }

  /**
   * Update player names mid-match without resetting score.
   */
  setPlayerNames(name1, name2) {
    if (typeof name1 === 'string' && name1.trim()) {
      this.players[0].name = name1.trim().slice(0, 20);
    }
    if (typeof name2 === 'string' && name2.trim()) {
      this.players[1].name = name2.trim().slice(0, 20);
    }
  }

  _concludeRound(loserIndex, reason, previousFragment, finalFragment, offendingLetter) {
    const winnerIndex = 1 - loserIndex;
    this.players[winnerIndex].score += 1;

    const { safeMoves, trapMoves } = this.dictionary.getNextMoves(previousFragment);
    const sampleWordsFromPrev = this.dictionary.getSampleCompletions(previousFragment, 6);

    const outcome = {
      roundNumber: this.roundNumber,
      loserIndex,
      winnerIndex,
      loserName: this.players[loserIndex].name,
      winnerName: this.players[winnerIndex].name,
      reason,
      previousFragment,
      finalFragment,
      offendingLetter,
      analysis: {
        safeMoves: safeMoves.slice(0, 12),
        safeMoveCount: safeMoves.length,
        trapMoves: trapMoves.slice(0, 8),
        trapMoveCount: trapMoves.length,
        sampleWordsFromPrev,
      },
    };

    const matchWon = this.targetWins > 0 && this.players[winnerIndex].score >= this.targetWins;
    this.status = matchWon ? 'match_over' : 'round_over';
    this.outcome = outcome;

    this.roundHistory.unshift({
      roundNumber: this.roundNumber,
      finalFragment,
      reason,
      loserIndex,
      winnerIndex,
      loserName: this.players[loserIndex].name,
      winnerName: this.players[winnerIndex].name,
      moveCount: this.moves.length,
    });

    return outcome;
  }
}

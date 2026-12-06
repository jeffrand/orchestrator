/**
 * Optional AI opponent for solo play in Last Letter.
 *
 * - 'casual': picks varied safe continuations; only falls into a dead end if forced.
 * - 'sharp': runs a bounded depth-limited minimax search to steer the opponent
 *   toward forced dead-end words.
 */

const COMMON_OPENERS = ['s', 'c', 'p', 't', 'b', 'm', 'a', 'r', 'd', 'f', 'g', 'h', 'l', 'w'];

/**
 * Bounded alpha-beta evaluation for Dead-End Ghost.
 * Returns +1 if side-to-move has a forced win within `depth`, -1 if forced loss, 0 if uncertain.
 */
function minimax(dictionary, prefix, depth, memo) {
  const key = `${prefix}|${depth}`;
  if (memo.has(key)) return memo.get(key);

  const { safeMoves } = dictionary.getNextMoves(prefix);
  if (safeMoves.length === 0) {
    // Side to move has no safe continuations: any valid word finishes and loses!
    memo.set(key, -1);
    return -1;
  }

  if (depth === 0) {
    memo.set(key, 0);
    return 0;
  }

  let best = -1;
  // Cap branching slightly on shallow prefixes to keep response snappy (<30ms).
  const candidates = safeMoves.length > 10 ? safeMoves.slice(0, 10) : safeMoves;
  for (const move of candidates) {
    const childScore = -minimax(dictionary, prefix + move.letter, depth - 1, memo);
    if (childScore > best) best = childScore;
    if (best === 1) break;
  }

  memo.set(key, best);
  return best;
}

/**
 * Pick a letter for the AI bot given the current fragment.
 * @param {import('./dictionary.js').WordDictionary} dictionary
 * @param {string} fragment
 * @param {'casual' | 'sharp'} [difficulty]
 * @param {() => number} [rng]
 * @returns {{ letter: string, forcedLoss: boolean }}
 */
export function chooseBotMove(dictionary, fragment, difficulty = 'casual', rng = Math.random) {
  const prefix = fragment.toLowerCase();

  if (prefix.length === 0) {
    const pick = COMMON_OPENERS[Math.floor(rng() * COMMON_OPENERS.length)];
    return { letter: pick, forcedLoss: false };
  }

  const { safeMoves, trapMoves } = dictionary.getNextMoves(prefix);

  // Forced loss: every remaining valid letter finishes a word!
  if (safeMoves.length === 0) {
    if (trapMoves.length > 0) {
      const pick = trapMoves[Math.floor(rng() * trapMoves.length)];
      return { letter: pick.letter, forcedLoss: true };
    }
    return { letter: 'x', forcedLoss: true };
  }

  if (difficulty === 'sharp' && prefix.length >= 2) {
    const memo = new Map();
    const depth = prefix.length >= 4 ? 4 : 3;
    const winning = [];
    const neutral = [];

    for (const move of safeMoves) {
      const score = -minimax(dictionary, prefix + move.letter, depth, memo);
      if (score === 1) winning.push(move);
      else if (score === 0) neutral.push(move);
    }

    const pool = winning.length > 0 ? winning : neutral.length > 0 ? neutral : safeMoves;
    const pick = pool[Math.floor(rng() * pool.length)];
    return { letter: pick.letter, forcedLoss: false };
  }

  // Casual: prefer moves that keep a reasonable branch alive without feeling robotic.
  const pick = safeMoves[Math.floor(rng() * safeMoves.length)];
  return { letter: pick.letter, forcedLoss: false };
}

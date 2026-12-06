/**
 * Compact sorted-array English dictionary with O(log N) prefix & extension queries.
 *
 * Designed specifically for Last Letter (Dead-End Ghost):
 * - existsPrefix: at least one valid dictionary word starts with `prefix`
 * - isWord: `prefix` itself is a valid dictionary word
 * - hasExtensions: at least one strictly longer dictionary word starts with `prefix`
 */

const ALPHABET = 'abcdefghijklmnopqrstuvwxyz';

/**
 * Decode a front-coded dictionary string into a sorted array of lowercase words.
 * Each line starts with a base-36 digit (0-9, a-z) giving the shared prefix length
 * with the previous word, followed directly by the suffix.
 *
 * @param {string} text
 * @returns {string[]}
 */
export function decodeFrontCoded(text) {
  const words = [];
  let prev = '';
  let start = 0;
  const len = text.length;

  while (start < len) {
    let end = text.indexOf('\n', start);
    if (end === -1) end = len;
    if (end > start) {
      let lineEnd = end;
      if (text.charCodeAt(lineEnd - 1) === 13) lineEnd--; // strip \r
      if (lineEnd > start) {
        const code = text.charCodeAt(start);
        const shared = code <= 57 ? code - 48 : code - 87; // '0'-'9' -> 0-9, 'a'-'z' -> 10-35
        const word = (shared > 0 ? prev.slice(0, shared) : '') + text.slice(start + 1, lineEnd);
        words.push(word);
        prev = word;
      }
    }
    start = end + 1;
  }

  return words;
}

/**
 * Binary search: returns first index `i` such that `arr[i] >= target`.
 * @param {string[]} arr
 * @param {string} target
 * @returns {number}
 */
function lowerBound(arr, target) {
  let lo = 0;
  let hi = arr.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (arr[mid] < target) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

export class WordDictionary {
  /**
   * @param {string[]} sortedWords - Lexicographically sorted, deduplicated lowercase words.
   */
  constructor(sortedWords) {
    this.words = sortedWords;
  }

  /**
   * Construct from an arbitrary unsorted iterable of words (useful for unit tests).
   * @param {Iterable<string>} rawWords
   * @returns {WordDictionary}
   */
  static fromWords(rawWords) {
    const clean = new Set();
    for (const raw of rawWords) {
      const w = String(raw).trim().toLowerCase();
      if (/^[a-z]{2,}$/.test(w)) {
        clean.add(w);
      }
    }
    return new WordDictionary(Array.from(clean).sort());
  }

  /**
   * Construct from front-coded text.
   * @param {string} text
   * @returns {WordDictionary}
   */
  static fromFrontCoded(text) {
    return new WordDictionary(decodeFrontCoded(text));
  }

  get size() {
    return this.words.length;
  }

  /**
   * Evaluate a word fragment in O(log N).
   * @param {string} rawPrefix
   * @returns {{ existsPrefix: boolean, isWord: boolean, hasExtensions: boolean }}
   */
  evaluate(rawPrefix) {
    const prefix = rawPrefix.toLowerCase();
    if (prefix.length === 0) {
      return {
        existsPrefix: this.words.length > 0,
        isWord: false,
        hasExtensions: this.words.length > 0,
      };
    }

    const idx = lowerBound(this.words, prefix);
    if (idx >= this.words.length || !this.words[idx].startsWith(prefix)) {
      return { existsPrefix: false, isWord: false, hasExtensions: false };
    }

    const exact = this.words[idx] === prefix;
    const hasExtensions = exact
      ? idx + 1 < this.words.length && this.words[idx + 1].startsWith(prefix)
      : true;

    return {
      existsPrefix: true,
      isWord: exact,
      hasExtensions,
    };
  }

  /**
   * Find the shortest valid word starting with `prefix` (preferring strictly longer words if requested).
   * Scans up to `scanCap` matches so queries stay instant even on short prefixes.
   * @param {string} prefix
   * @param {boolean} strictlyLonger
   * @param {number} scanCap
   * @returns {string | null}
   */
  findRepresentativeWord(prefix, strictlyLonger = false, scanCap = 120) {
    const p = prefix.toLowerCase();
    let idx = lowerBound(this.words, p);
    let best = null;
    let scanned = 0;

    while (idx < this.words.length && scanned < scanCap) {
      const w = this.words[idx];
      if (!w.startsWith(p)) break;
      if (!strictlyLonger || w.length > p.length) {
        if (best === null || w.length < best.length) {
          best = w;
          if (best.length <= p.length + 2) break;
        }
      }
      idx++;
      scanned++;
    }

    return best;
  }

  /**
   * Enumerate every valid next letter from `prefix`, split into:
   * - safeMoves: letters that keep the game alive (at least one strictly longer word exists)
   * - trapMoves: letters that immediately finish a word with no further extensions (dead end)
   *
   * @param {string} rawPrefix
   * @returns {{ safeMoves: Array<{ letter: string, sampleWord: string }>, trapMoves: Array<{ letter: string, word: string }> }}
   */
  getNextMoves(rawPrefix) {
    const prefix = rawPrefix.toLowerCase();
    const safeMoves = [];
    const trapMoves = [];

    for (let i = 0; i < ALPHABET.length; i++) {
      const letter = ALPHABET[i];
      const next = prefix + letter;
      const ev = this.evaluate(next);
      if (!ev.existsPrefix) continue;

      if (ev.hasExtensions) {
        const sampleWord = this.findRepresentativeWord(next, true) || next;
        safeMoves.push({ letter, sampleWord });
      } else {
        trapMoves.push({ letter, word: next });
      }
    }

    return { safeMoves, trapMoves };
  }

  /**
   * Return up to `limit` diverse valid words strictly extending `prefix`.
   * @param {string} rawPrefix
   * @param {number} limit
   * @returns {string[]}
   */
  getSampleCompletions(rawPrefix, limit = 8) {
    const { safeMoves, trapMoves } = this.getNextMoves(rawPrefix);
    const out = [];
    const seen = new Set();

    for (const m of safeMoves) {
      if (out.length >= limit) break;
      if (!seen.has(m.sampleWord)) {
        seen.add(m.sampleWord);
        out.push(m.sampleWord);
      }
    }

    for (const t of trapMoves) {
      if (out.length >= limit) break;
      if (!seen.has(t.word)) {
        seen.add(t.word);
        out.push(t.word);
      }
    }

    return out;
  }
}

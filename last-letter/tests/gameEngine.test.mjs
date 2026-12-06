import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import { WordDictionary, decodeFrontCoded } from '../src/dictionary.js';
import { GameEngine, LOSS_REASON } from '../src/gameEngine.js';
import { chooseBotMove } from '../src/bot.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const DICT_PATH = path.resolve(__dirname, '../data/dictionary.txt');

const fullDictText = fs.readFileSync(DICT_PATH, 'utf8');
const fullDict = WordDictionary.fromFrontCoded(fullDictText);

test('front-coded dictionary decodes cleanly and stays sorted', () => {
  const words = decodeFrontCoded(fullDictText);
  assert.ok(words.length > 200000, `Expected >200k words, got ${words.length}`);
  for (let i = 1; i < words.length; i++) {
    assert.ok(words[i - 1] < words[i], `Dictionary not strictly sorted at index ${i}: ${words[i - 1]} vs ${words[i]}`);
  }
  // Ensure common words, plurals, and modern words exist
  for (const w of ['cat', 'cats', 'box', 'boxes', 'apple', 'apples', 'orange', 'oranges', 'hello', 'jazzy', 'star', 'start', 'pizza', 'pizzas', 'emoji']) {
    const ev = fullDict.evaluate(w);
    assert.equal(ev.isWord, true, `Expected "${w}" to be a valid dictionary word`);
  }
  // Ensure every single letter a-z can open a round
  for (const ch of 'abcdefghijklmnopqrstuvwxyz') {
    const ev = fullDict.evaluate(ch);
    assert.equal(ev.existsPrefix, true, `Letter "${ch}" should have valid words`);
    assert.equal(ev.hasExtensions, true, `Letter "${ch}" should have extensions`);
  }
});

test('two players alternate turns while valid extensions remain (including extendable real words)', () => {
  const dict = WordDictionary.fromWords(['star', 'start', 'starts', 'stare', 'starfish']);
  const game = new GameEngine(dict, { targetWins: 3 });

  // P1: S -> continues, P2's turn
  let res = game.playLetter('S');
  assert.equal(res.accepted, true);
  assert.equal(res.status, 'playing');
  assert.equal(game.currentPlayerIndex, 1);

  // P2: T -> continues, P1's turn
  res = game.playLetter('t');
  assert.equal(res.status, 'playing');
  assert.equal(game.currentPlayerIndex, 0);

  // P1: A -> continues, P2's turn
  res = game.playLetter('a');
  assert.equal(res.status, 'playing');
  assert.equal(game.currentPlayerIndex, 1);

  // P2: R -> forms "star" (a real word!), MUST NOT LOSE because "start"/"stare"/"starfish" extend it!
  res = game.playLetter('r');
  assert.equal(res.status, 'playing');
  assert.equal(res.move.isRealWord, true);
  assert.equal(res.move.hasExtensions, true);
  assert.equal(game.fragment, 'star');
  assert.equal(game.currentPlayerIndex, 0);

  // P1: T -> forms "start" (real word, still extends to "starts")
  res = game.playLetter('t');
  assert.equal(res.status, 'playing');
  assert.equal(res.move.isRealWord, true);
  assert.equal(game.currentPlayerIndex, 1);

  // P2: S -> forms "starts" (real word with NO more letters possible to add!) -> P2 LOSES!
  res = game.playLetter('s');
  assert.equal(res.status, 'round_over');
  assert.equal(res.outcome.reason, LOSS_REASON.FINISHED);
  assert.equal(res.outcome.loserIndex, 1);
  assert.equal(res.outcome.winnerIndex, 0);
  assert.equal(res.outcome.finalFragment, 'starts');
  assert.equal(game.players[0].score, 1);
  assert.equal(game.players[1].score, 0);
});

test('player loses immediately on full dictionary terminal word (HELLO, JAZZY, ORANGES)', () => {
  for (const terminalWord of ['hello', 'jazzy', 'oranges', 'aardvark']) {
    const game = new GameEngine(fullDict, { targetWins: 3 });
    let lastRes;
    for (let i = 0; i < terminalWord.length; i++) {
      lastRes = game.playLetter(terminalWord[i]);
      if (i < terminalWord.length - 1) {
        assert.equal(lastRes.status, 'playing', `Expected "${terminalWord.slice(0, i + 1)}" to keep playing`);
      }
    }
    assert.equal(lastRes.status, 'round_over', `Expected "${terminalWord}" to end the round`);
    assert.equal(lastRes.outcome.reason, LOSS_REASON.FINISHED);
    const expectedLoser = (terminalWord.length - 1) % 2;
    assert.equal(lastRes.outcome.loserIndex, expectedLoser);
    assert.equal(lastRes.outcome.winnerIndex, 1 - expectedLoser);
  }
});

test('player loses immediately when adding a letter that makes any real word impossible', () => {
  const game = new GameEngine(fullDict, { targetWins: 3 });
  assert.equal(game.playLetter('c').status, 'playing'); // P1 -> c
  assert.equal(game.playLetter('a').status, 'playing'); // P2 -> ca
  assert.equal(game.playLetter('t').status, 'playing'); // P1 -> cat (real word, extendable!)
  assert.equal(game.fragmentIsWord, true);

  // P2 plays 'z' -> "catz" cannot begin any real word -> P2 loses!
  const res = game.playLetter('z');
  assert.equal(res.status, 'round_over');
  assert.equal(res.outcome.reason, LOSS_REASON.IMPOSSIBLE);
  assert.equal(res.outcome.loserIndex, 1);
  assert.equal(res.outcome.winnerIndex, 0);
  assert.equal(res.outcome.previousFragment, 'cat');
  assert.equal(res.outcome.finalFragment, 'catz');
  assert.ok(res.outcome.analysis.safeMoves.length > 0, 'Should report valid continuations from "cat"');
});

test('post-round analysis distinguishes safe continuations from dead-end traps', () => {
  const dict = WordDictionary.fromWords(['hell', 'hello', 'hellcat', 'hellcats', 'hellion']);
  const game = new GameEngine(dict, { targetWins: 3 });
  for (const ch of 'hell') {
    assert.equal(game.playLetter(ch).status, 'playing');
  }
  // P1 plays 'o' -> "hello" finishes the word!
  const res = game.playLetter('o');
  assert.equal(res.outcome.reason, LOSS_REASON.FINISHED);
  const safeLetters = res.outcome.analysis.safeMoves.map((m) => m.letter);
  const trapLetters = res.outcome.analysis.trapMoves.map((m) => m.letter);
  assert.deepEqual(safeLetters, ['c', 'i']);
  assert.deepEqual(trapLetters, ['o']);
});

test('rejects invalid input and moves after round ends', () => {
  const game = new GameEngine(fullDict, { targetWins: 1 });
  assert.equal(game.playLetter('1').accepted, false);
  assert.equal(game.playLetter('ab').accepted, false);
  assert.equal(game.playLetter('').accepted, false);

  game.playLetter('q');
  const loss = game.playLetter('z'); // "qz" impossible
  assert.equal(loss.status, 'match_over');
  assert.equal(game.playLetter('a').accepted, false);
});

test('alternates starting player across rounds and declares match winner at targetWins', () => {
  const game = new GameEngine(fullDict, { targetWins: 2 });

  // Round 1: P1 starts, P2 makes impossible move "qz" -> P1 wins (1-0)
  assert.equal(game.startingPlayerIndex, 0);
  game.playLetter('q');
  game.playLetter('z');
  assert.equal(game.status, 'round_over');
  assert.equal(game.players[0].score, 1);

  // Round 2: P2 starts! P2 plays 'q', P1 plays 'z' -> P2 wins (1-1)
  game.startNextRound();
  assert.equal(game.roundNumber, 2);
  assert.equal(game.startingPlayerIndex, 1);
  assert.equal(game.currentPlayerIndex, 1);
  game.playLetter('q');
  game.playLetter('z');
  assert.equal(game.status, 'round_over');
  assert.equal(game.players[1].score, 1);

  // Round 3: P1 starts again, P2 resigns -> P1 wins match (2-1)
  game.startNextRound();
  assert.equal(game.startingPlayerIndex, 0);
  game.playLetter('s');
  const end = game.concedeRound(LOSS_REASON.RESIGNED);
  assert.equal(end.status, 'match_over');
  assert.equal(end.outcome.winnerIndex, 0);
  assert.equal(game.players[0].score, 2);
  assert.equal(game.roundHistory.length, 3);
});

test('AI bot chooses safe moves when available and accepts forced dead-ends gracefully', () => {
  const dict = WordDictionary.fromWords(['hell', 'hello', 'hellcat', 'hellcats']);
  // On "hell", 'o' loses immediately while 'c' continues safely.
  const moveCasual = chooseBotMove(dict, 'hell', 'casual', () => 0);
  assert.equal(moveCasual.letter, 'c');
  assert.equal(moveCasual.forcedLoss, false);

  const moveSharp = chooseBotMove(dict, 'hell', 'sharp', () => 0);
  assert.equal(moveSharp.letter, 'c');
  assert.equal(moveSharp.forcedLoss, false);

  // On "hellcat", only 's' exists ("hellcats") which is a forced dead end.
  const forced = chooseBotMove(dict, 'hellcat', 'sharp', () => 0);
  assert.equal(forced.letter, 's');
  assert.equal(forced.forcedLoss, true);
});

# Last Letter — Two-Player Word Duel

A two-player word spelling game where players alternate adding one letter at a time:
- **Finish the word (no possible letters left to add) → You lose.**
- **Add a letter that makes any real word impossible → You lose.**
- **Spell a real word that still has longer extensions (e.g., `STAR` → `START`, `STARE`, `STARFISH`) → Play continues.**

## Run Locally

```bash
python3 last-letter/server.py --port 8080
```

Then open `http://127.0.0.1:8080/` in your browser.

## Run Tests

```bash
node --test last-letter/tests/gameEngine.test.mjs
```

## Rebuild Dictionary Pack

```bash
python3 last-letter/scripts/build_dictionary.py
```

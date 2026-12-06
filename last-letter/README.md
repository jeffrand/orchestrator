# Last Letter — Two-Player Word Duel

A two-player word spelling game where players alternate adding one letter at a time—either **Online** via shareable room links (`/?room=CODE`), **2 Players** on one device, or **vs AI**:
- **Finish the word (no possible letters left to add) → You lose.**
- **Add a letter that makes any real word impossible → You lose.**
- **Spell a real word that still has longer extensions (e.g., `STAR` → `START`, `STARE`, `STARFISH`) → Play continues.**

## Run Locally (Full Multiplayer + Static UI)

Requires Node.js 18+ (zero external npm dependencies):

```bash
node last-letter/server.mjs --port 8080
```

Then open `http://127.0.0.1:8080/` in your browser:
- Switch to **Online**, click **Create Room**, and share the generated `/?room=CODE` (or `/room/CODE`) link with Player 2.
- Check server health anytime at `GET /api/health`.

*(For static-only local pass-and-play without Online rooms, `python3 last-letter/server.py --port 8080` also works.)*

## Deploy as a Live Public App

`last-letter/Dockerfile` runs `node server.mjs` bound to `0.0.0.0:$PORT` with zero external dependencies, ready for **Fly.io**, **Render**, or **Railway**:

```bash
docker build -t last-letter last-letter
docker run -p 8080:8080 last-letter
```

## Run Tests

```bash
node --test last-letter/tests/gameEngine.test.mjs last-letter/tests/multiplayer.test.mjs
```

## Rebuild Dictionary Pack

```bash
python3 last-letter/scripts/build_dictionary.py
```

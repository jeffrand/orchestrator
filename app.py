"""Root entrypoint for PromptSwap (supports --port, PORT, and APP_PORT)."""

from promptswap.server import run_server

if __name__ == "__main__":
    run_server()

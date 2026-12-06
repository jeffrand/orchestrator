#!/usr/bin/env python3
"""Zero-dependency static server for the Last Letter game app."""

from __future__ import annotations

import argparse
import functools
import http.server
import pathlib
import socketserver


class QuietHandler(http.server.SimpleHTTPRequestHandler):
    extensions_map = {
        **http.server.SimpleHTTPRequestHandler.extensions_map,
        ".js": "application/javascript; charset=utf-8",
        ".mjs": "application/javascript; charset=utf-8",
        ".css": "text/css; charset=utf-8",
        ".html": "text/html; charset=utf-8",
        ".txt": "text/plain; charset=utf-8",
        ".json": "application/json; charset=utf-8",
    }

    def log_message(self, format: str, *args: object) -> None:
        return


def main() -> None:
    parser = argparse.ArgumentParser(description="Serve the Last Letter web app locally.")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8080, help="Bind port (default: 8080; 0 for ephemeral)")
    args = parser.parse_args()

    app_dir = pathlib.Path(__file__).resolve().parent
    handler = functools.partial(QuietHandler, directory=str(app_dir))

    with socketserver.TCPServer((args.host, args.port), handler) as httpd:
        bound_port = httpd.server_address[1]
        print(f"Serving Last Letter at http://{args.host}:{bound_port}/", flush=True)
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()

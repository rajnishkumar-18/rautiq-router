#!/usr/bin/env python3
# Copyright (c) 2026 Rajnish Kumar (Rautiq Pay). All Rights Reserved.
# Unauthorized copying, redistribution, or commercial use is subject to the LICENSE file in the repository root.

"""Lightweight local server + CORS-free reverse proxy for Rautiq Pay Ops Dashboard."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import requests

RUST_ENGINE_URL = "http://127.0.0.1:8080"
DASHBOARD_PORT = 8090
HTML_FILE = Path(__file__).parent / "ops_dashboard.html"


class DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        # Keep terminal clean by silencing 1-second background polling logs
        if "/proxy/metrics" in self.path or "/proxy/v1/state" in self.path or "/proxy/v1/ai/active-rules" in self.path:
            return
        super().log_message(fmt, *args)

    def _proxy(self, method: str):
        target_path = self.path[len("/proxy") :] or "/"
        url = f"{RUST_ENGINE_URL}{target_path}"
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length > 0 else None
        headers = {}
        if "Content-Type" in self.headers:
            headers["Content-Type"] = self.headers["Content-Type"]

        try:
            resp = requests.request(method, url, data=body, headers=headers, timeout=5)
            self.send_response(resp.status_code)
            self.send_header("Content-Type", resp.headers.get("Content-Type", "application/json"))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(resp.content)
        except requests.RequestException as exc:
            self.send_response(502)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(f'{{"error": "Rust engine unreachable: {exc}"}}'.encode("utf-8"))

    def do_GET(self):
        if self.path in ("/", "/ops_dashboard.html"):
            content = HTML_FILE.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(content)
            return
        if self.path.startswith("/proxy/"):
            self._proxy("GET")
            return
        self.send_error(404, "Not Found")

    def do_POST(self):
        if self.path.startswith("/proxy/"):
            self._proxy("POST")
            return
        self.send_error(404, "Not Found")


if __name__ == "__main__":
    print(f"Rautiq Pay Ops Dashboard running -> http://127.0.0.1:{DASHBOARD_PORT}")
    print(f"Proxying Rust Engine telemetry  -> {RUST_ENGINE_URL}")
    ThreadingHTTPServer(("127.0.0.1", DASHBOARD_PORT), DashboardHandler).serve_forever()
"""
server.py
=========
Servidor HTTP da simulação, construído apenas com a biblioteca padrão do
Python (http.server). Não há dependências externas.

Rotas:
  GET  /          -> página da interface (web/index.html)
  GET  /state     -> snapshot do estado atual (JSON)
  GET  /events    -> stream de eventos em tempo real (Server-Sent Events)
  POST /cmd       -> executa um comando de controle (JSON no corpo)

A camada web é apenas o "painel de controle". O algoritmo distribuído de
fato (passagem de token entre processos via TCP) acontece no controller/node.
"""

from __future__ import annotations

import json
import os
import queue
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .controller import SimulationController

WEB_DIR = os.path.join(os.path.dirname(__file__), "web")


class Handler(BaseHTTPRequestHandler):
    controller: SimulationController = None  # type: ignore[assignment]

    # Silencia o log padrão (uma linha por requisição) para não poluir.
    def log_message(self, fmt, *args):  # noqa: A003
        pass

    # ------------------------------------------------------------------ GET
    def do_GET(self) -> None:
        if self.path in ("/", "/index.html"):
            self._serve_file("index.html", "text/html; charset=utf-8")
        elif self.path == "/state":
            self._send_json(self.controller.state())
        elif self.path == "/events":
            self._serve_events()
        else:
            self.send_error(404, "Nao encontrado")

    def _serve_file(self, name: str, content_type: str) -> None:
        path = os.path.join(WEB_DIR, name)
        try:
            with open(path, "rb") as fh:
                body = fh.read()
        except OSError:
            self.send_error(404, "Arquivo nao encontrado")
            return
        try:
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            pass

    def _serve_events(self) -> None:
        """Mantém a conexão aberta e empurra eventos via SSE."""
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "keep-alive")
        self.end_headers()

        q = self.controller.subscribe()
        try:
            # Envia o estado inicial para sincronizar a UI ao conectar.
            self._sse_write({"event": "ESTADO", "state": self.controller.state()})
            while True:
                try:
                    ev = q.get(timeout=10)
                    self._sse_write(ev)
                except queue.Empty:
                    # Comentário keep-alive (mantém a conexão viva).
                    self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            # Cliente desconectou (reload, reconexão SSE): encerramento normal.
            pass
        finally:
            self.controller.unsubscribe(q)

    def _sse_write(self, data: dict) -> None:
        payload = "data: " + json.dumps(data, ensure_ascii=False) + "\n\n"
        self.wfile.write(payload.encode("utf-8"))
        self.wfile.flush()

    # ----------------------------------------------------------------- POST
    def do_POST(self) -> None:
        if self.path != "/cmd":
            self.send_error(404, "Nao encontrado")
            return
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length) if length else b"{}"
        try:
            cmd = json.loads(raw.decode("utf-8"))
        except (ValueError, json.JSONDecodeError):
            self.send_error(400, "JSON invalido")
            return

        self._dispatch(cmd)
        self._send_json({"ok": True})

    def _dispatch(self, cmd: dict) -> None:
        c = self.controller
        action = cmd.get("action")
        if action == "setup":
            c.setup(cmd.get("n", 6))
        elif action == "start":
            c.start()
        elif action == "pause":
            c.pause(bool(cmd.get("value", True)))
        elif action == "request":
            c.request_cs(int(cmd["node"]))
        elif action == "kill":
            c.kill(int(cmd["node"]))
        elif action == "revive":
            c.revive(int(cmd["node"]))
        elif action == "lose_token":
            c.lose_token()
        elif action == "cs_ms":
            c.set_cs_ms(int(cmd["value"]))
        elif action == "delay_ms":
            c.set_delay_ms(int(cmd["value"]))
        elif action == "auto":
            c.set_auto(bool(cmd.get("value", False)))

    # ----------------------------------------------------------------- util
    def _send_json(self, obj: dict) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            # Cliente abortou a requisição (ex.: fetch cancelado): ignora.
            pass


def serve(host: str = "127.0.0.1", port: int = 8000) -> None:
    controller = SimulationController()
    controller.setup(6)  # anel inicial com 6 processos
    Handler.controller = controller

    httpd = ThreadingHTTPServer((host, port), Handler)
    print("=" * 60)
    print("  Token Ring - Exclusao Mutua Distribuida")
    print(f"  Interface:  http://{host}:{port}")
    print("  Encerrar:   Ctrl+C")
    print("=" * 60)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nEncerrando...")
    finally:
        controller.shutdown()
        httpd.server_close()

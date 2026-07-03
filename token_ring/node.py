"""
node.py
=======
Implementação de um *processo* (nó) do Algoritmo de Exclusão Mútua
Distribuído baseado em Token Ring.

Cada nó é, ao mesmo tempo:
  - SERVIDOR: mantém um socket TCP escutando em 127.0.0.1:(BASE_PORT + id),
    aguardando a chegada do TOKEN vindo do antecessor no anel.
  - CLIENTE: ao terminar de usar o token, abre uma conexão TCP com o
    sucessor (id + 1, módulo N) e envia o TOKEN adiante.

A comunicação entre nós é feita por TCP usando um protocolo de mensagens
em JSON terminadas por '\n' (uma mensagem por linha). Apenas o nó que
detém o token pode entrar na Seção Crítica (SC), o que garante a
exclusão mútua: como existe um único token circulando no anel, nunca há
dois processos na SC ao mesmo tempo.
"""

from __future__ import annotations

import json
import socket
import socketserver
import threading
import time
from dataclasses import dataclass
from typing import Callable, Optional


# ---------------------------------------------------------------------------
# Protocolo de mensagens (camada de aplicação sobre TCP)
# ---------------------------------------------------------------------------
TYPE_TOKEN = "TOKEN"  # carrega o token de exclusão mútua entre os processos


def encode(msg: dict) -> bytes:
    """Serializa uma mensagem como uma linha JSON (framing por newline)."""
    return (json.dumps(msg) + "\n").encode("utf-8")


def decode(line: bytes) -> dict:
    """Desserializa uma linha recebida pelo socket em um dicionário."""
    return json.loads(line.decode("utf-8").strip())


# ---------------------------------------------------------------------------
# Contexto compartilhado: liga o nó ao controlador da simulação
# ---------------------------------------------------------------------------
@dataclass
class NodeContext:
    """
    Tudo o que um nó precisa para operar, injetado pelo controlador.
    Mantém o nó desacoplado da camada web/controle.
    """
    total: int                       # quantidade de processos no anel (N)
    base_port: int                   # porta base; nó i escuta em base_port + i
    emit: Callable[[dict], None]     # publica um evento para a UI/log
    is_alive: Callable[[int], bool]  # consulta se o nó j está "vivo"
    get_cs_ms: Callable[[], int]     # duração da SC (ms), ajustável em runtime
    get_delay_ms: Callable[[], int]  # atraso entre receber e repassar (ms)
    consume_drop: Callable[[], bool] # consome (1x) um pedido de "perder token"
    paused: threading.Event          # quando setado, o token fica retido
    stopped: threading.Event         # sinaliza encerramento da simulação

    def port_of(self, node_id: int) -> int:
        return self.base_port + node_id


# ---------------------------------------------------------------------------
# Servidor TCP do nó
# ---------------------------------------------------------------------------
class _Handler(socketserver.StreamRequestHandler):
    """Trata UMA conexão: lê uma mensagem e a entrega ao nó dono do servidor."""

    def handle(self) -> None:
        line = self.rfile.readline()
        if not line:
            return
        try:
            msg = decode(line)
        except (ValueError, json.JSONDecodeError):
            return
        # O nó é anexado à instância do servidor (ver RingNode.start).
        node: "RingNode" = self.server.node  # type: ignore[attr-defined]
        if msg.get("type") == TYPE_TOKEN:
            node.on_token_received(msg)


class _ThreadingTCPServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True   # evita "address already in use" ao reiniciar
    daemon_threads = True        # threads de conexão não travam o encerramento


class RingNode:
    """Um processo participante do anel."""

    def __init__(self, node_id: int, ctx: NodeContext):
        self.id = node_id
        self.ctx = ctx
        self.host = "127.0.0.1"
        self.port = ctx.port_of(node_id)

        # Estado observável do processo
        self.has_token = False
        self.wants_cs = False
        self.in_cs = False

        self._server: Optional[_ThreadingTCPServer] = None
        self._server_thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()

    # -- ciclo de vida do servidor -----------------------------------------
    def start(self) -> None:
        """Sobe o socket servidor que escuta o token do antecessor."""
        self._server = _ThreadingTCPServer((self.host, self.port), _Handler)
        # Anexa o nó ao servidor para o handler ter acesso a ele.
        self._server.node = self  # type: ignore[attr-defined]
        self._server_thread = threading.Thread(
            target=self._server.serve_forever,
            name=f"node-{self.id}-server",
            daemon=True,
        )
        self._server_thread.start()

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None

    # -- recepção do token (papel de SERVIDOR) -----------------------------
    def on_token_received(self, msg: dict) -> None:
        """
        Chamado quando o TOKEN chega via TCP. Aqui o processo decide se usa
        a Seção Crítica e, em seguida, repassa o token ao próximo do anel.
        """
        if self.ctx.stopped.is_set():
            return

        with self._lock:
            self.has_token = True
        self.ctx.emit({
            "event": "TOKEN_RECEBIDO",
            "node": self.id,
            "lap": msg.get("lap", 0),
        })

        # Pedido de "perder token" pendente: descarta o token neste salto.
        if self.ctx.consume_drop():
            with self._lock:
                self.has_token = False
            self.ctx.emit({"event": "TOKEN_PERDIDO", "node": self.id})
            return

        # Se o processo deseja a SC, ele a utiliza ENQUANTO segura o token.
        # Como o token é único, nenhum outro processo entra na SC nesse meio
        # tempo -> exclusão mútua garantida.
        if self.wants_cs and self.ctx.is_alive(self.id):
            self._enter_critical_section()

        # Respeita o "pause" da simulação: o token fica retido neste nó.
        self._wait_while_paused()
        if self.ctx.stopped.is_set():
            return

        # Atraso de pacing para a circulação ser visível na animação.
        self._interruptible_sleep(self.ctx.get_delay_ms() / 1000.0)
        if self.ctx.stopped.is_set():
            return

        self._pass_token(msg.get("lap", 0))

    def _enter_critical_section(self) -> None:
        with self._lock:
            self.in_cs = True
        self.ctx.emit({"event": "ENTROU_SC", "node": self.id})

        # "Trabalho" dentro da seção crítica.
        self._interruptible_sleep(self.ctx.get_cs_ms() / 1000.0)

        with self._lock:
            self.in_cs = False
            self.wants_cs = False
        self.ctx.emit({"event": "SAIU_SC", "node": self.id})

    # -- repasse do token (papel de CLIENTE) -------------------------------
    def _pass_token(self, lap: int) -> None:
        """
        Repassa o token para o próximo nó VIVO no anel. Se o sucessor
        imediato estiver inativo, pula para o seguinte (reconfiguração
        simples do anel em caso de falha).
        """
        with self._lock:
            if not self.has_token:
                return  # token pode ter sido "perdido" (descartado)
            self.has_token = False

        n = self.ctx.total
        for step in range(1, n + 1):
            target = (self.id + step) % n
            if target == self.id:
                # Deu a volta completa: ninguém mais vivo além de si mesmo.
                break
            if not self.ctx.is_alive(target):
                continue

            new_lap = lap + 1 if target < self.id else lap
            msg = {"type": TYPE_TOKEN, "from": self.id, "lap": new_lap}
            if self._send_to(target, msg):
                self.ctx.emit({
                    "event": "TOKEN_ENVIADO",
                    "from": self.id,
                    "to": target,
                })
                return
            # Falha de conexão: nó caiu durante o envio -> tenta o próximo.

        # Não há para quem enviar (todos os outros inativos): retém o token.
        with self._lock:
            self.has_token = True

    def _send_to(self, target: int, msg: dict) -> bool:
        """Abre uma conexão TCP curta com o sucessor e envia uma mensagem."""
        port = self.ctx.port_of(target)
        try:
            with socket.create_connection((self.host, port), timeout=1.0) as sock:
                sock.sendall(encode(msg))
            return True
        except OSError:
            return False

    # -- utilidades --------------------------------------------------------
    def _wait_while_paused(self) -> None:
        while self.ctx.paused.is_set() and not self.ctx.stopped.is_set():
            time.sleep(0.05)

    def _interruptible_sleep(self, seconds: float) -> None:
        """Sleep que acorda cedo se a simulação for encerrada."""
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if self.ctx.stopped.is_set():
                return
            time.sleep(min(0.05, max(0.0, deadline - time.monotonic())))

    # -- injeção de falhas -------------------------------------------------
    def drop_token(self) -> bool:
        """Descarta o token (simula perda de token)."""
        with self._lock:
            if self.has_token:
                self.has_token = False
                return True
        return False

    def inject_token(self, lap: int = 0) -> None:
        """Recebe um token recém-gerado (usado na regeneração)."""
        self.on_token_received({"type": TYPE_TOKEN, "from": -1, "lap": lap})

    def snapshot(self) -> dict:
        return {
            "id": self.id,
            "port": self.port,
            "has_token": self.has_token,
            "wants_cs": self.wants_cs,
            "in_cs": self.in_cs,
            "alive": self.ctx.is_alive(self.id),
        }

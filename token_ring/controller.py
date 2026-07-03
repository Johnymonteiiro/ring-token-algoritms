"""
controller.py
=============
Plano de controle da simulação do Token Ring.

O controlador NÃO faz parte do algoritmo distribuído em si (que acontece
entre os nós, via TCP). Ele é o "operador" da simulação: cria os processos,
expõe operações para a interface web (pedir SC, derrubar/reativar nó,
perder token, etc.) e observa os eventos emitidos pelos nós para:

  1. transmiti-los à UI (via Server-Sent Events);
  2. detectar perda de token e regenerá-lo (tolerância a falhas);
  3. verificar continuamente a INVARIANTE de exclusão mútua
     (no máximo um processo na Seção Crítica por vez).
"""

from __future__ import annotations

import queue
import random
import threading
import time
from collections import deque
from typing import Dict, List

from .node import RingNode, NodeContext

BASE_PORT = 6000  # nó i escuta em BASE_PORT + i


class SimulationController:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.nodes: Dict[int, RingNode] = {}
        self.total = 0

        # Configuração ajustável em tempo de execução
        self.cs_ms = 1800           # tempo na Seção Crítica
        self.delay_ms = 900         # atraso de circulação do token
        self.auto_mode = False      # gera pedidos de SC aleatórios

        # Estado de vida de cada processo (id -> vivo?)
        self._alive: Dict[int, bool] = {}

        # Sinais compartilhados com os nós
        self.paused = threading.Event()
        self.stopped = threading.Event()
        self._drop_pending = threading.Event()  # pedido de "perder token"

        # Eventos -> assinantes (cada conexão SSE tem sua fila)
        self._subscribers: List["queue.Queue[dict]"] = []
        self.history: deque = deque(maxlen=200)
        self.seq = 0

        # Detecção de perda de token
        self._last_token_activity = time.monotonic()
        self.running = False

        # Estatísticas e invariante
        self.cs_count = 0
        self.in_cs_now: set[int] = set()
        self.mutex_ok = True

        # Threads de fundo
        self._monitor = threading.Thread(target=self._monitor_loop, daemon=True)
        self._monitor.start()

    # ------------------------------------------------------------------ setup
    def setup(self, n: int) -> None:
        """(Re)constrói o anel com n processos."""
        n = max(2, min(12, int(n)))
        with self._lock:
            self._teardown_locked()
            self.total = n
            self._alive = {i: True for i in range(n)}
            self.in_cs_now.clear()
            self.cs_count = 0
            self.mutex_ok = True
            self.running = False
            self.paused.clear()

            for i in range(n):
                ctx = NodeContext(
                    total=n,
                    base_port=BASE_PORT,
                    emit=self._on_event,
                    is_alive=lambda j: self._alive.get(j, False),
                    get_cs_ms=lambda: self.cs_ms,
                    get_delay_ms=lambda: self.delay_ms,
                    consume_drop=self._consume_drop,
                    paused=self.paused,
                    stopped=self.stopped,
                )
                node = RingNode(i, ctx)
                node.start()
                self.nodes[i] = node

        time.sleep(0.2)  # garante que todos os sockets servidores subiram
        self._emit_meta("ANEL_CRIADO", {"n": n, "base_port": BASE_PORT})

    def _teardown_locked(self) -> None:
        for node in self.nodes.values():
            node.stop()
        self.nodes.clear()

    # --------------------------------------------------------------- operações
    def start(self) -> None:
        """Injeta o token inicial no nó 0 e dá início à circulação."""
        with self._lock:
            if not self.nodes or self.running:
                return
            self.running = True
            self.paused.clear()
            self._last_token_activity = time.monotonic()
            first = min(i for i in self.nodes if self._alive.get(i))
        self._emit_meta("INICIADO", {"token_em": first})
        # Dispara a recepção em uma thread para não bloquear a chamada HTTP.
        threading.Thread(
            target=self.nodes[first].inject_token, daemon=True
        ).start()

    def pause(self, value: bool) -> None:
        if value:
            self.paused.set()
            self._emit_meta("PAUSADO", {})
        else:
            self.paused.clear()
            self._emit_meta("RETOMADO", {})

    def request_cs(self, node_id: int) -> None:
        node = self.nodes.get(node_id)
        if node and self._alive.get(node_id):
            node.wants_cs = True
            self._emit_meta("PEDIU_SC", {"node": node_id})

    def kill(self, node_id: int) -> None:
        if node_id in self._alive:
            self._alive[node_id] = False
            node = self.nodes.get(node_id)
            if node:
                node.drop_token()  # se segurava o token, ele se perde
            self._emit_meta("NO_CAIU", {"node": node_id})

    def revive(self, node_id: int) -> None:
        if node_id in self._alive:
            self._alive[node_id] = True
            self._emit_meta("NO_REATIVADO", {"node": node_id})

    def lose_token(self) -> None:
        """Descarta o token onde quer que ele esteja (simula perda)."""
        for node in self.nodes.values():
            if node.drop_token():
                self._emit_meta("TOKEN_PERDIDO", {"node": node.id})
                return
        # Token em trânsito no momento: o próximo nó a recebê-lo o descartará.
        self._drop_pending.set()
        self._emit_meta("TOKEN_PERDIDO_PENDENTE", {})

    def _consume_drop(self) -> bool:
        if self._drop_pending.is_set():
            self._drop_pending.clear()
            return True
        return False

    def set_cs_ms(self, value: int) -> None:
        self.cs_ms = max(200, min(8000, int(value)))

    def set_delay_ms(self, value: int) -> None:
        self.delay_ms = max(100, min(4000, int(value)))

    def set_auto(self, value: bool) -> None:
        self.auto_mode = bool(value)
        self._emit_meta("AUTO", {"on": self.auto_mode})

    # ----------------------------------------------------- eventos / assinaturas
    def subscribe(self) -> "queue.Queue[dict]":
        q: "queue.Queue[dict]" = queue.Queue(maxsize=1000)
        with self._lock:
            self._subscribers.append(q)
        return q

    def unsubscribe(self, q: "queue.Queue[dict]") -> None:
        with self._lock:
            if q in self._subscribers:
                self._subscribers.remove(q)

    def _on_event(self, ev: dict) -> None:
        """Recebe eventos vindos dos nós e atualiza estado/estatísticas."""
        name = ev.get("event")
        if name in ("TOKEN_RECEBIDO", "TOKEN_ENVIADO", "ENTROU_SC", "SAIU_SC"):
            self._last_token_activity = time.monotonic()

        if name == "ENTROU_SC":
            self.in_cs_now.add(ev["node"])
            self.cs_count += 1
            if len(self.in_cs_now) > 1:
                self.mutex_ok = False  # invariante violada (não deve ocorrer)
        elif name == "SAIU_SC":
            self.in_cs_now.discard(ev["node"])

        self._broadcast(ev)

    def _emit_meta(self, name: str, data: dict) -> None:
        ev = {"event": name}
        ev.update(data)
        self._broadcast(ev)

    def _broadcast(self, ev: dict) -> None:
        with self._lock:
            self.seq += 1
            ev = {**ev, "seq": self.seq, "t": round(time.time(), 3)}
            self.history.append(ev)
            for q in list(self._subscribers):
                try:
                    q.put_nowait(ev)
                except queue.Full:
                    pass

    # ------------------------------------------------------------- monitor loop
    def _monitor_loop(self) -> None:
        """Regenera o token se a circulação parar e dirige o modo automático."""
        while not self.stopped.is_set():
            time.sleep(0.3)
            if not self.running or self.paused.is_set():
                self._last_token_activity = time.monotonic()
                continue

            # Janela segura: maior que (SC + atraso) para não duplicar token.
            timeout = (self.cs_ms + self.delay_ms) / 1000.0 + 3.0
            idle = time.monotonic() - self._last_token_activity
            if idle > timeout and any(self._alive.values()):
                self._regenerate_token()

            if self.auto_mode and random.random() < 0.04:
                alive = [i for i, a in self._alive.items() if a]
                if alive:
                    self.request_cs(random.choice(alive))

    def _regenerate_token(self) -> None:
        first = min((i for i, a in self._alive.items() if a), default=None)
        if first is None:
            return
        self._last_token_activity = time.monotonic()
        self._emit_meta("TOKEN_REGENERADO", {"node": first})
        threading.Thread(
            target=self.nodes[first].inject_token, daemon=True
        ).start()

    # ------------------------------------------------------------------ estado
    def state(self) -> dict:
        with self._lock:
            nodes = [self.nodes[i].snapshot() for i in sorted(self.nodes)]
        return {
            "total": self.total,
            "running": self.running,
            "paused": self.paused.is_set(),
            "auto": self.auto_mode,
            "cs_ms": self.cs_ms,
            "delay_ms": self.delay_ms,
            "cs_count": self.cs_count,
            "mutex_ok": self.mutex_ok,
            "in_cs": sorted(self.in_cs_now),
            "nodes": nodes,
        }

    def shutdown(self) -> None:
        self.stopped.set()
        with self._lock:
            self._teardown_locked()

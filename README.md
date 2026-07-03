# Exclusão Mútua Distribuída — Token Ring

> **Sistemas Distribuídos — UFSC, Campus Araranguá** · Grupo 4
> Python 3 (somente biblioteca padrão) · Interface web interativa

Simulador **executável e observável** do algoritmo de exclusão mútua distribuída por
**anel com passagem de token**. N processos formam um anel lógico; um único *token*
circula entre eles por **sockets TCP reais**, e **somente o processo que detém o token
pode entrar na Seção Crítica (SC)**. Como o token é único, a exclusão mútua é garantida
*por construção*. Uma interface web permite controlar a simulação, injetar falhas e
observar a invariante de exclusão mútua em tempo real.

![Simulador Token Ring](docs/screenshot.png)

---

## Sumário

1. [O algoritmo](#1-o-algoritmo)
2. [Estrutura do projeto](#2-estrutura-do-projeto)
3. [Tecnologias usadas](#3-tecnologias-usadas)
4. [Como rodar](#4-como-rodar)

---

## 1. O algoritmo

### 1.1 Modelo do sistema

- **N processos** `P0, P1, …, P(N-1)` dispostos em um **anel lógico unidirecional**:
  o sucessor de `Pi` é `P((i+1) mod N)`.
- Cada processo é, ao mesmo tempo, **servidor e cliente** TCP:
  - **Servidor** — escuta em `127.0.0.1:(6000 + i)` aguardando o token do antecessor;
  - **Cliente** — abre uma conexão TCP com o sucessor e repassa o token adiante.
- **Comunicação assíncrona por troca de mensagens**, sem memória compartilhada e sem
  relógio global. A única mensagem do algoritmo é o **token**.
- O **recurso compartilhado** é abstraído pela **Seção Crítica (SC)**.

```
porta(i)     = 6000 + i
sucessor(i)  = (i + 1) mod N
```

### 1.2 Princípio: privilégio único (token-based)

Este é um algoritmo **baseado em token** (privilégio), por oposição aos baseados em
permissão (Lamport, Ricart–Agrawala). A regra é uma só:

> **Um processo só entra na SC se detiver o token. O token é único no sistema.**

Disso decorre a **exclusão mútua por construção**: como há no máximo um token e ele não
pode ser detido por dois processos ao mesmo tempo, no máximo um processo está na SC em
qualquer instante — sem necessidade de relógios lógicos, votação ou acordo entre mensagens.

### 1.3 Máquina de estados do processo

Cada `Pi` mantém um estado local mínimo ([node.py:105](token_ring/node.py#L105)):

| Variável | Significado |
|----------|-------------|
| `has_token` | detém o token? (o privilégio) |
| `wants_cs`  | deseja entrar na SC? (requisição pendente) |
| `in_cs`     | está atualmente na SC? |

A transição central ocorre ao **receber o token**
([`on_token_received`](token_ring/node.py#L133)):

```text
RECEBE token
  → has_token := true
  → SE (wants_cs ∧ vivo):
        in_cs := true
        «usa o recurso por cs_ms»          # segura o token o tempo todo
        in_cs := false ; wants_cs := false
  → has_token := false
  → REPASSA o token ao próximo nó vivo
```

A ordem é o que garante a segurança: o processo **usa a SC inteira antes de repassar o
token** ([node.py:159-185](token_ring/node.py#L159)). O token nunca sai do processo
enquanto ele está dentro da SC.

### 1.4 Protocolo de mensagens

O token trafega como uma **linha JSON terminada por `\n`** (framing por *newline*) sobre
TCP ([node.py:37-44](token_ring/node.py#L37)):

```json
{"type": "TOKEN", "from": 2, "lap": 3}
```

| Campo  | Significado |
|--------|-------------|
| `type` | tipo da mensagem (`"TOKEN"`) |
| `from` | id do processo que enviou |
| `lap`  | contador de voltas completas no anel |

```python
def encode(msg: dict) -> bytes:
    return (json.dumps(msg) + "\n").encode("utf-8")

def decode(line: bytes) -> dict:
    return json.loads(line.decode("utf-8").strip())
```

**Detalhe técnico importante:** o token **não é um objeto que viaja e é mutado** — a cada
salto a mensagem é descartada e uma nova é criada. O privilégio real é a flag distribuída
`has_token`; o invariante do sistema é *"exatamente um `has_token == true`"*. O único campo
que evolui é `lap`, recalculado a cada repasse ([node.py:208](token_ring/node.py#L208)), e
é puramente estatístico — não afeta a exclusão mútua.

### 1.5 Circulação e topologia do anel

O repasse implementa a aritmética modular do anel e o **bypass de nós inativos**
([`_pass_token`](token_ring/node.py#L188)):

```python
for step in range(1, n + 1):
    target = (self.id + step) % n      # próximo no anel
    if not self.ctx.is_alive(target):
        continue                       # pula nós inativos (tolerância a falha)
    if self._send_to(target, msg):     # envia uma linha JSON via TCP
        return                         # entregue → fim
```

Quando ninguém deseja a SC, o token circula continuamente (com um atraso de *pacing*
`delay_ms`, apenas para a animação ser visível). Isso é uma característica do algoritmo:
**há tráfego mesmo em ociosidade** — o custo é ~1 mensagem por unidade de tempo,
independentemente da demanda.

### 1.6 Diagramas de sequência

**Circulação do token e entrada na SC (plano do algoritmo, TCP):**

```mermaid
sequenceDiagram
    autonumber
    participant P0 as P0 (:6000)
    participant P1 as P1 (:6001)
    participant P2 as P2 (:6002)

    Note over P0: detém o token, não quer a SC
    P0->>P1: TCP {type:TOKEN, from:0}
    Note over P1: quer a SC → entra
    P1-->>P1: ENTROU_SC (usa o recurso)
    P1-->>P1: SAIU_SC
    P1->>P2: TCP {type:TOKEN, from:1}
    Note over P2: não quer a SC → repassa
    P2->>P0: TCP {type:TOKEN, from:2, lap:1}
    Note over P0,P2: token completou uma volta (lap+1)
```

**Controle e observação pela interface web (plano de controle, HTTP/SSE):**

```mermaid
sequenceDiagram
    participant UI as Navegador (UI)
    participant WEB as Servidor HTTP
    participant CTL as Controlador
    participant Pi as Processo Pi

    UI->>WEB: POST /cmd {action:"request", node:i}
    WEB->>CTL: request_cs(i)
    CTL->>Pi: marca wants_cs = true
    Note over Pi: ao receber o token, entra na SC
    Pi-->>CTL: emit ENTROU_SC / SAIU_SC
    CTL-->>WEB: evento na fila SSE
    WEB-->>UI: data: {event:"ENTROU_SC", node:i}
    UI-->>UI: anima o token + atualiza a lâmpada
```

### 1.7 Propriedades de correção

**Segurança (exclusão mútua).** Por indução, há sempre ≤ 1 token: a inicialização injeta
um único token em `P0`, e a regeneração só ocorre após detecção *segura* de perda. Entrar
na SC exige `has_token`; logo, ≤ 1 processo na SC. O controlador **verifica isso em tempo
real**: conta `in_cs_now` e, se `len > 1`, marca `mutex_ok = False`
([controller.py:193-197](token_ring/controller.py#L193)) — é a "lâmpada de invariante" da UI.

**Vivacidade (ausência de starvation).** O token visita os processos em ordem circular.
Um processo que pede a SC a obtém em **no máximo uma volta completa** do anel — espera
limitada (*bounded waiting*).

**Ausência de deadlock.** Após usar a SC, o processo repassa o token incondicionalmente.
O único cenário de bloqueio — token perdido — é coberto pela regeneração (§1.8).

### 1.8 Tolerância a falhas

O Token Ring puro é frágil; esta implementação adiciona as duas correções clássicas:

- **Queda de processo (nó inativo).** Ao repassar, o detentor **pula** os nós marcados
  como inativos via o `continue` no laço modular ([node.py:205](token_ring/node.py#L205)) —
  reconfiguração dinâmica do anel.
- **Perda de token.** Um **monitor** no controlador detecta ausência de atividade do token
  por uma janela segura `cs_ms + delay_ms + 3s` e **regenera** o token no menor id ativo
  ([`_monitor_loop` / `_regenerate_token`](token_ring/controller.py#L220)).

O timeout é o ponto técnico delicado: curto demais → risco de **dois tokens** (viola a
segurança); longo demais → recuperação lenta (degrada a vivacidade). A janela é
deliberadamente maior que o maior intervalo legítimo sem movimento (`SC + atraso`).

---

## 2. Estrutura do projeto

```
token-ring-mutex/
├── run.py                     # ponto de entrada (CLI) — sobe o servidor web
├── token_ring/
│   ├── node.py                # RingNode: servidor/cliente TCP + lógica do token e da SC
│   ├── controller.py          # SimulationController: orquestra nós, monitor, invariante
│   ├── server.py              # servidor HTTP (UI, /state, /events SSE, /cmd) — stdlib
│   └── web/
│       └── index.html         # interface (anel SVG, controles, log de eventos)
├── docs/
│   └── screenshot.png
├── requirements.txt           # vazio — somente biblioteca padrão
└── README.md
```

A aplicação se divide em **dois planos bem separados**:

| Plano | Módulo | Responsabilidade |
|-------|--------|------------------|
| **Algoritmo** (distribuído) | [`node.py`](token_ring/node.py) — `RingNode` | Cada nó: socket servidor TCP, recepção do token (`on_token_received`), uso da SC (`_enter_critical_section`), repasse ao sucessor (`_pass_token`), injeção de falhas (`drop_token`). |
| **Algoritmo** (orquestração) | [`controller.py`](token_ring/controller.py) — `SimulationController` | Cria/destrói o anel (`setup`), operações de controle, **monitor de perda de token** + regeneração, verificação da **invariante** de exclusão mútua, distribuição de eventos. |
| **Controle / observação** | [`server.py`](token_ring/server.py) — `Handler` | Servidor HTTP: serve a UI e expõe `GET /state`, `GET /events` (SSE), `POST /cmd`. |
| **Controle / observação** | [`web/index.html`](token_ring/web/index.html) | UI: desenha o anel em SVG, anima o token, envia comandos e consome eventos via `EventSource`. |
| **Entrada** | [`run.py`](run.py) | CLI (`--host`, `--port`) que inicializa o controlador e o servidor web. |

> O **controlador não faz parte do algoritmo distribuído** — ele é o "operador" da
> simulação. O algoritmo de fato ocorre **entre os nós**, peer-to-peer, via TCP.

### Fluxo de eventos (observabilidade)

```
RingNode.emit(ev)  →  Controller._on_event  →  _broadcast  →  fila SSE por assinante
                                                                      ↓
                                          GET /events  →  EventSource  →  UI (anima + log)
```

Cada nó publica eventos (`TOKEN_RECEBIDO`, `TOKEN_ENVIADO`, `ENTROU_SC`, `SAIU_SC`, …) via
um callback `emit`. O controlador atualiza estatísticas e a invariante, e replica o evento
para cada conexão SSE aberta. O navegador recebe e atualiza a visualização em tempo real.

---

## 3. Tecnologias usadas

**Sem dependências externas** — apenas Python 3 e a biblioteca padrão.

| Camada | Tecnologia |
|--------|-----------|
| Linguagem | **Python 3.8+** |
| Algoritmo (comunicação entre nós) | **TCP peer-to-peer** via `socket` + `socketserver.ThreadingTCPServer` |
| Concorrência | `threading` (servidor por nó, monitor, broadcast), `threading.Event` para pausa/parada |
| Servidor web | `http.server.ThreadingHTTPServer` |
| Controle UI → backend | **HTTP** `POST /cmd` (comandos em JSON) |
| Observação backend → UI | **Server-Sent Events** (`GET /events`) |
| Serialização | `json` (mensagens e estado), `queue` (filas SSE por assinante) |
| CLI | `argparse` |
| Frontend | **HTML + CSS + JavaScript puro** (sem framework), **SVG** para o anel, `EventSource` para SSE |

---

## 4. Como rodar

### Requisitos

- **Python 3.8+** — nada a instalar (somente a biblioteca padrão).

### Execução

```bash
python run.py                 # http://127.0.0.1:8000
python run.py --port 9000     # porta customizada
python run.py --host 0.0.0.0 --port 8000
```

Abra **http://127.0.0.1:8000** no navegador.

### Usando o simulador

| Ação | Efeito |
|------|--------|
| **Iniciar** | Injeta o token em `P0` e começa a circulação |
| **Pausar / Retomar** | Retém o token no nó atual para inspeção |
| **Pedir SC** (por processo) | O processo entra na SC na próxima vez que receber o token |
| **Derrubar / Reativar** | Simula falha/recuperação de um processo (o anel o contorna) |
| **Perder token** | Descarta o token; o monitor o **regenera** após o timeout |
| **Automático** | Gera pedidos de SC aleatórios para demonstração contínua |
| **Reconstruir anel** | Recria o anel com o número de processos escolhido (3–12) |
| **Velocidade / Tempo na SC** | Ajustam o ritmo da circulação e a duração da SC |

A **lâmpada "Exclusão mútua"** permanece **verde** enquanto a invariante for respeitada
(≤ 1 processo na SC) — é a verificação visual de que o algoritmo está correto.

> **Nota:** ao **reconstruir o anel**, a simulação volta ao estado *parado* (o backend
> reinicia o anel). Clique em **Iniciar** novamente para reinjetar o token.

### Configuração padrão

Os valores iniciais ficam em [`controller.py`](token_ring/controller.py): `BASE_PORT = 6000`,
`cs_ms = 1800` (tempo na SC), `delay_ms = 900` (atraso de circulação), anel inicial com 6
processos. Tudo é ajustável em tempo de execução pela interface.

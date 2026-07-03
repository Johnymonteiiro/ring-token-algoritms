#!/usr/bin/env python3
"""
run.py - Ponto de entrada da simulacao do Token Ring.

Uso:
    python run.py                 # http://127.0.0.1:8000
    python run.py --port 9000     # porta customizada
"""

import argparse

from token_ring.server import serve


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Simulacao do Algoritmo de Exclusao Mutua baseado em Token Ring."
    )
    parser.add_argument("--host", default="127.0.0.1", help="Host do servidor web")
    parser.add_argument("--port", type=int, default=8000, help="Porta do servidor web")
    args = parser.parse_args()
    serve(args.host, args.port)


if __name__ == "__main__":
    main()

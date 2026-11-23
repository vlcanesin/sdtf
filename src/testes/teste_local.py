#!/usr/bin/env python3
"""
Teste automático local: sobe 1 servidor e N clientes, envia números aleatórios
e compara a soma do servidor com a soma esperada.

Uso na raiz: python -m src.testes.teste_local [clientes=4] [req_por_cliente=500] [perda=0.0]
Ex.: python -m src.testes.teste_local 4 500 0.2
"""

import os
from pathlib import Path
import random
import re
import subprocess
import sys
import tempfile
import time

n_cli = int(sys.argv[1]) if len(sys.argv) > 1 else 4
n_req = int(sys.argv[2]) if len(sys.argv) > 2 else 500
perda = sys.argv[3] if len(sys.argv) > 3 else "0"

if n_cli < 1 or n_req < 1:
    raise SystemExit("A quantidade de clientes e de requisições deve ser maior que zero.")

porta = str(random.randint(20000, 40000))
env = dict(os.environ, SD_LOSS=perda)
py = sys.executable
raiz = Path(__file__).resolve().parents[2]
total_esperado = n_cli * n_req

# Grava a saída do servidor em arquivo, não em PIPE.
# Assim, milhares de mensagens não enchem o buffer e bloqueiam o servidor.
with tempfile.NamedTemporaryFile(
    mode="w", encoding="utf-8", suffix=".log", delete=False
) as log:
    caminho_log = log.name
    srv = subprocess.Popen(
        [py, "-u", "-m", "src.servidor", porta, "--parte1"],
        cwd=raiz,
        stdout=log,
        stderr=subprocess.STDOUT,
        text=True,
        env=env,
    )

esperado = 0
clis = []
t0 = None

try:
    # Dá tempo para o servidor abrir o socket.
    time.sleep(0.5)

    # Cria clientes e envia as entradas. Cada cliente deve encerrar após
    # receber os ACKs das requisições enviadas.
    for _ in range(n_cli):
        nums = [random.randint(1, 1000) for _ in range(n_req)]
        esperado += sum(nums)

        p = subprocess.Popen(
            [py, "-m", "src.cliente", porta, "127.0.0.1"],
            cwd=raiz,
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        clis.append(p)
        p.stdin.write("\n".join(map(str, nums)) + "\n")
        p.stdin.close()

    t0 = time.monotonic()

    # Espera todos os clientes terminarem; não assume que terminaram só
    # porque a entrada foi fechada.
    for p in clis:
        try:
            rc = p.wait(timeout=60)
        except subprocess.TimeoutExpired:
            p.kill()
            raise RuntimeError(
                "Um cliente não terminou em 60 s; pode estar aguardando ACKs."
            )
        if rc != 0:
            erro = p.stderr.read() if p.stderr else ""
            raise RuntimeError(f"Um cliente terminou com código {rc}. {erro}")

    dt = time.monotonic() - t0

    # Aguarda o log do servidor confirmar que todas as requisições foram
    # processadas. O contador num_reqs é global no servidor.
    deadline = time.monotonic() + 5
    linhas = []
    padrao = re.compile(r"\bnum_reqs\s+(\d+)\s+total_sum\s+(\d+)\b")

    while time.monotonic() < deadline:
        with open(caminho_log, encoding="utf-8", errors="replace") as f:
            linhas = f.read().splitlines()

        confirmou_total = any(
            (m := padrao.search(linha)) and int(m.group(1)) == total_esperado
            for linha in linhas
        )
        if confirmou_total:
            break
        time.sleep(0.05)

    if not confirmou_total:
        ultima_contagem = 0
        for linha in linhas:
            m = padrao.search(linha)
            if m:
                ultima_contagem = max(ultima_contagem, int(m.group(1)))
        raise RuntimeError(
            f"O servidor não confirmou {total_esperado} requisições. "
            f"Última contagem observada: {ultima_contagem}. "
            "Consulte o log do servidor para investigar."
        )

    # Usa a soma da linha em que o contador global atingiu o total esperado.
    soma_servidor = None
    for linha in linhas:
        m = padrao.search(linha)
        if m and int(m.group(1)) == total_esperado:
            soma_servidor = int(m.group(2))

    dups = sum("DUP!!" in linha for linha in linhas)

    print(
        f"requisicoes: {total_esperado}  tempo: {dt:.2f}s  "
        f"({total_esperado / dt:.0f} req/s)  duplicatas vistas: {dups}"
    )
    print(f"soma esperada: {esperado}   soma do servidor: {soma_servidor}")
    ok = soma_servidor == esperado
    print("OK" if ok else "FALHOU")
    sys.exit(0 if ok else 1)

except (RuntimeError, OSError) as e:
    print(f"ERRO NO TESTE: {e}", file=sys.stderr)
    try:
        with open(caminho_log, encoding="utf-8", errors="replace") as f:
            ultimas = f.read().splitlines()[-15:]
        if ultimas:
            print("Últimas linhas do log do servidor:", file=sys.stderr)
            print("\\n".join(ultimas), file=sys.stderr)
    except OSError:
        pass
    sys.exit(1)

finally:
    for p in clis:
        if p.poll() is None:
            p.kill()
        try:
            p.wait(timeout=2)
        except subprocess.TimeoutExpired:
            pass

    if srv.poll() is None:
        srv.terminate()
        try:
            srv.wait(timeout=3)
        except subprocess.TimeoutExpired:
            srv.kill()
            srv.wait()

    try:
        os.unlink(caminho_log)
    except OSError:
        pass

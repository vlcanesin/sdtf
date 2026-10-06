#!/usr/bin/env python3
"""
Teste automático local: sobe 1 servidor e N clientes (mesma máquina), manda
números aleatórios e confere se a soma final do servidor == soma esperada.

Uso: python3 teste_local.py [clientes=4] [req_por_cliente=500] [perda=0.0]
Ex.: python3 teste_local.py 4 500 0.2     # simula 20% de perda de pacotes
"""
import os
import random
import subprocess
import sys
import time

n_cli = int(sys.argv[1]) if len(sys.argv) > 1 else 4
n_req = int(sys.argv[2]) if len(sys.argv) > 2 else 500
perda = sys.argv[3] if len(sys.argv) > 3 else '0'
porta = str(random.randint(20000, 40000))
env = dict(os.environ, SD_LOSS=perda)
py = sys.executable

srv = subprocess.Popen([py, 'servidor.py', porta], stdout=subprocess.PIPE, text=True, env=env)
time.sleep(0.5)

esperado = 0
clis = []
for _ in range(n_cli):
    nums = [random.randint(1, 1000) for _ in range(n_req)]
    esperado += sum(nums)
    p = subprocess.Popen([py, 'cliente.py', porta, '127.0.0.1'], stdin=subprocess.PIPE,
                         stdout=subprocess.DEVNULL, text=True, env=env)
    p.stdin.write('\n'.join(map(str, nums)) + '\n')
    p.stdin.close()                      # Ctrl+D: cliente termina após enviar tudo
    clis.append(p)

t0 = time.time()
for p in clis:
    p.wait()
dt = time.time() - t0
time.sleep(0.3)
srv.terminate()
saida = srv.communicate()[0].strip().splitlines()

ultima = [l for l in saida if ' client ' in l and 'DUP!!' not in l][-1]
obtido = int(ultima.split()[-1])
dups = sum('DUP!!' in l for l in saida)
total = n_cli * n_req
print(f'requisicoes: {total}  tempo: {dt:.2f}s  ({total/dt:.0f} req/s)  duplicatas vistas: {dups}')
print(f'soma esperada: {esperado}   soma do servidor: {obtido}')
print('OK' if obtido == esperado else 'FALHOU')
sys.exit(0 if obtido == esperado else 1)

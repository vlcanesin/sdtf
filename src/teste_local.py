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

# Lê a quantidade de clientes, requisições por cliente e a taxa de perda.
n_cli = int(sys.argv[1]) if len(sys.argv) > 1 else 4
n_req = int(sys.argv[2]) if len(sys.argv) > 2 else 500
perda = sys.argv[3] if len(sys.argv) > 3 else '0'

# Escolhe uma porta aleatória para o servidor.
porta = str(random.randint(20000, 40000))

# Configura a variável de ambiente usada para simular perdas de pacotes.
env = dict(os.environ, SD_LOSS=perda)

# Obtém o caminho do interpretador Python atual.
py = sys.executable

# Inicia o servidor e captura sua saída para análise posterior.
srv = subprocess.Popen(
    [py, 'servidor.py', porta],
    stdout=subprocess.PIPE,
    text=True,
    env=env
)

# Aguarda brevemente a inicialização do servidor.
time.sleep(0.5)

# Inicializa a soma esperada e a lista de processos clientes.
esperado = 0
clis = []

# Cria e executa cada cliente com números aleatórios.
for _ in range(n_cli):
    # Gera os números que serão enviados pelo cliente.
    nums = [random.randint(1, 1000) for _ in range(n_req)]

    # Acumula a soma esperada de todas as requisições.
    esperado += sum(nums)

    # Inicia o cliente e prepara sua entrada padrão para receber os números.
    p = subprocess.Popen(
        [py, 'cliente.py', porta, '127.0.0.1'],
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        text=True,
        env=env
    )

    # Envia todos os números pela entrada padrão.
    p.stdin.write('\n'.join(map(str, nums)) + '\n')

    # Fecha a entrada para sinalizar EOF e permitir o encerramento do cliente.
    p.stdin.close()

    # Armazena o processo para acompanhar sua conclusão.
    clis.append(p)

# Registra o instante inicial da medição.
t0 = time.time()

# Aguarda todos os clientes terminarem o processamento.
for p in clis:
    p.wait()

# Calcula o tempo total de execução dos clientes.
dt = time.time() - t0

# Aguarda a saída final do servidor ficar disponível.
time.sleep(0.3)

# Encerra o servidor e captura todas as mensagens exibidas.
srv.terminate()
saida = srv.communicate()[0].strip().splitlines()

# Localiza a última requisição não duplicada registrada pelo servidor.
ultima = [
    l for l in saida
    if ' client ' in l and 'DUP!!' not in l
][-1]

# Extrai a soma acumulada registrada nessa requisição.
obtido = int(ultima.split()[-1])

# Conta quantas mensagens de requisições duplicadas foram exibidas.
dups = sum('DUP!!' in l for l in saida)

# Calcula a quantidade total de requisições enviadas pelos clientes.
total = n_cli * n_req

# Exibe a quantidade de requisições, o tempo, a taxa e as duplicatas.
print(
    f'requisicoes: {total}  tempo: {dt:.2f}s  '
    f'({total/dt:.0f} req/s)  duplicatas vistas: {dups}'
)

# Compara a soma esperada com a soma registrada pelo servidor.
print(f'soma esperada: {esperado}   soma do servidor: {obtido}')

# Informa se o teste passou ou falhou.
print('OK' if obtido == esperado else 'FALHOU')

# Retorna código 0 em caso de sucesso ou 1 se as somas forem diferentes.
sys.exit(0 if obtido == esperado else 1)
#!/usr/bin/env python3
"""
Cliente do serviço distribuído de soma.
Uso: python3 cliente.py <porta> [endereco_de_descoberta]

O 2º argumento é opcional e serve só para testes (ex.: 127.0.0.1 para rodar
cliente e servidor na mesma máquina). Por padrão a descoberta usa broadcast
em 255.255.255.255.

Threads: (1) leitura da entrada padrão, (2) escrita na tela, (3) principal
(protocolo de rede). Ctrl+C ou Ctrl+D encerram o cliente.
"""
import os
import queue
import socket
import sys
import threading

from descoberta import descobrir_servidor
from interface import InterfaceCliente
from processamento import ProcessamentoCliente
import protocolo as P

TIMEOUT = float(os.environ.get('SD_TIMEOUT_MS', '10')) / 1000.0   # padrão: 10 ms


def thread_leitura(fila, ui):
    """Lê números da entrada padrão e os coloca na fila. None = fim (Ctrl+D)."""
    try:
        while True:
            linha = sys.stdin.readline()
            if linha == '':                    # EOF / Ctrl+D
                break
            linha = linha.strip()
            if not linha:
                continue
            try:
                valor = int(linha)
            except ValueError:
                ui.erro(f'"{linha}" nao e um inteiro')
                continue
            if not 1 <= valor <= P.MASK64:
                ui.erro('o numero deve ser inteiro positivo (ate 64 bits)')
                continue
            fila.put(valor)                    # fila limitada => backpressure
    finally:
        fila.put(None)


def main():
    if len(sys.argv) not in (2, 3) or not sys.argv[1].isdigit():
        sys.exit('Uso: python3 cliente.py <porta> [endereco_de_descoberta]')
    porta = int(sys.argv[1])
    destino = sys.argv[2] if len(sys.argv) == 3 else '255.255.255.255'

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    sock.bind(('', 0))

    ui = InterfaceCliente()
    ui.start()
    try:
        # ---- fase de descoberta
        servidor = descobrir_servidor(sock, porta, destino)
        ui.servidor_encontrado(servidor[0])

        # ---- fase de processamento
        proc = ProcessamentoCliente(sock, servidor, ui, TIMEOUT)
        fila = queue.Queue(maxsize=10000)
        threading.Thread(target=thread_leitura, args=(fila, ui),
                         name='leitura', daemon=True).start()
        while True:
            valor = fila.get()
            if valor is None:
                break
            proc.enviar(valor)
    except KeyboardInterrupt:
        pass
    finally:
        # Etapa 2: aqui o cliente avisará o manager que está saindo (EXIT).
        ui.stop()
        sock.close()


if __name__ == '__main__':
    main()

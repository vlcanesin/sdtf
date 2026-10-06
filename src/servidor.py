#!/usr/bin/env python3
"""Servidor do serviço distribuído de soma.   Uso: python3 servidor.py <porta>"""
import signal
import socket
import sys

import protocolo as P
from descoberta import DescobertaServidor
from interface import InterfaceServidor
from processamento import EstadoServidor, ProcessamentoServidor


def main():
    if len(sys.argv) != 2 or not sys.argv[1].isdigit():
        sys.exit('Uso: python3 servidor.py <porta>')
    porta = int(sys.argv[1])

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:   # buffer de recepção grande: absorve rajadas de muitos clientes
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16 * 1024 * 1024)
    except OSError:
        pass
    sock.bind(('', porta))           # '' = 0.0.0.0: recebe unicast E broadcast

    estado = EstadoServidor()
    ui = InterfaceServidor()
    descoberta = DescobertaServidor(estado, sock)
    processamento = ProcessamentoServidor(estado, sock, ui)

    # SIGTERM (kill) encerra de forma limpa, esvaziando a fila de saída
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))

    ui.start()
    ui.inicio()
    recv = sock.recvfrom
    unpack = P.unpack
    try:
        while True:
            data, addr = recv(64)
            msg = unpack(data)
            if msg is None:
                continue
            if msg[0] == P.MSG_REQUISICAO:
                processamento.tratar(addr, msg[1], msg[2])
            elif msg[0] == P.MSG_DESCOBERTA:
                descoberta.tratar(addr)
    except KeyboardInterrupt:
        pass
    finally:
        ui.stop()
        sock.close()


if __name__ == '__main__':
    main()

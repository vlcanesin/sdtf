"""
descoberta.py - Subserviço de Descoberta.

  * Servidor (passivo): ao receber DESCOBERTA, registra o cliente na tabela e
    responde em unicast com DESCOBERTA_ACK.
  * Cliente (ativo): envia DESCOBERTA em broadcast até receber resposta.
"""
import socket

import protocolo as P


class DescobertaServidor:
    def __init__(self, estado, sock):
        self.estado = estado
        self.send = P.make_sender(sock)
        self._ack = P.pack_descoberta_ack()

    def tratar(self, addr):
        self.estado.registrar(addr)
        self.send(self._ack, addr)


def descobrir_servidor(sock, porta, destino='255.255.255.255', intervalo=1.0):
    """
    Bloqueia até um servidor responder. Devolve (ip, porta) do servidor.
    O socket do cliente precisa ter SO_BROADCAST habilitado.
    """
    send = P.make_sender(sock)
    pkt = P.pack_descoberta()
    sock.settimeout(intervalo)
    while True:
        try:
            send(pkt, (destino, porta))
        except OSError:
            pass                     # rede ainda indisponível: tenta de novo
        try:
            data, addr = sock.recvfrom(64)
        except socket.timeout:
            continue
        msg = P.unpack(data)
        if msg and msg[0] == P.MSG_DESCOBERTA_ACK:
            return addr

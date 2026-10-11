"""
descoberta.py - Subserviço de Descoberta.

  * Servidor (passivo): ao receber DESCOBERTA, registra o cliente na tabela e
    responde em unicast com DESCOBERTA_ACK.
  * Cliente (ativo): envia DESCOBERTA em broadcast até receber resposta.
"""

import socket

import protocolo as P
from utils import log


class DescobertaServidor:
    """Registra clientes que solicitam descoberta e responde com confirmação."""

    def __init__(self, estado, sock):
        # Armazena o estado compartilhado do servidor.
        self.estado = estado

        # Prepara a função de envio de mensagens.
        self.send = P.make_sender(sock)

        # Cria a mensagem de confirmação de descoberta.
        self._ack = P.pack_descoberta_ack()

    def tratar(self, addr):
        """Registra o cliente e envia a confirmação para seu endereço."""

        # Adiciona o cliente à tabela de clientes registrados.
        self.estado.registrar(addr)

        # Envia a confirmação diretamente ao cliente.
        self.send(self._ack, addr)


def descobrir_servidor(sock, porta, destino='255.255.255.255', intervalo=1.0):
    """
    Envia mensagens de descoberta até receber uma resposta válida.
    Devolve o endereço IP e a porta do servidor encontrado.
    """

    # Prepara a função de envio e monta a mensagem de descoberta.
    send = P.make_sender(sock)
    pkt = P.pack_descoberta()

    # Define o tempo máximo de espera por uma resposta.
    sock.settimeout(intervalo)

    # Repete a descoberta até encontrar um servidor.
    while True:
        try:
            # Envia a descoberta para o destino informado.
            log(f"Socket {sock} enviando mensagem de descoberta")
            send(pkt, (destino, porta))
        except OSError:
            # Tenta novamente caso a rede esteja indisponível.
            pass

        try:
            # Aguarda uma resposta do servidor.
            data, addr = sock.recvfrom(64)
        except socket.timeout:
            # Reinicia o ciclo quando o tempo de espera termina.
            continue

        # Decodifica a mensagem recebida.
        msg = P.unpack(data)

        # Retorna o endereço do servidor que confirmou a descoberta.
        if msg and msg[0] == P.MSG_DESCOBERTA_ACK:
            return addr

"""
descoberta.py - Subserviço de Descoberta.

  * Servidor (passivo): ao receber DESCOBERTA, registra o cliente na tabela e
    responde em unicast com DESCOBERTA_ACK.
  * Cliente (ativo): envia DESCOBERTA em broadcast até receber resposta.
"""

import socket

import src.protocolo as P
from src.utils import log


class DescobertaServidor:
    """Registra clientes que solicitam descoberta e responde com confirmação."""

    def __init__(self, estado, sock):
        # Armazena o estado compartilhado do servidor.
        self.estado = estado

        # Prepara a função de envio de mensagens.
        self.send = P.make_sender(sock)

    def tratar(self, addr, sessao):
        """Registra o cliente e envia a confirmação para seu endereço."""

        log(f"DESCOBERTA recebida do cliente {addr}, sessão {sessao}")

        # Adiciona o cliente à tabela de clientes registrados.
        self.estado.registrar(addr, sessao)

        # Envia a confirmação diretamente ao cliente.
        log(f"Tentando enviar DESCOBERTA_ACK ao cliente {addr}, sessão {sessao}")
        self.send(P.pack_descoberta_ack(sessao), addr)


def descobrir_servidor(sock, porta, sessao, destino='255.255.255.255', intervalo=1.0):
    """
    Envia mensagens de descoberta até receber uma resposta válida.
    Devolve o endereço IP e a porta do servidor encontrado.
    """

    # Prepara a função de envio e monta a mensagem de descoberta.
    send = P.make_sender(sock)
    pkt = P.pack_descoberta(sessao)

    # Define o tempo máximo de espera por uma resposta.
    sock.settimeout(intervalo)

    tentativa = 0
    log(f"Iniciando descoberta: destino={destino}:{porta}, sessão={sessao}, timeout={intervalo}s")

    # Repete a descoberta até encontrar um servidor.
    while True:
        tentativa += 1
        try:
            # Envia a descoberta para o destino informado.
            log(f"Tentativa {tentativa}: enviando DESCOBERTA para {destino}:{porta}")

            send(pkt, (destino, porta))
        except OSError as exc:
            # Tenta novamente caso a rede esteja indisponível.
            log(f"Erro ao enviar DESCOBERTA para {destino}:{porta}: {exc}", prefix="WARNG")

        try:
            # Aguarda uma resposta do servidor.
            data, addr = sock.recvfrom(64)
            log(f"Datagrama recebido de {addr}: {len(data)} byte(s)")
        except (socket.timeout, ConnectionResetError, ConnectionRefusedError):
            # Reinicia o ciclo quando o tempo de espera termina.
            log(f"Tentativa {tentativa}: timeout aguardando DESCOBERTA_ACK; iniciando nova tentativa")
            continue

        # Decodifica a mensagem recebida.
        msg = P.unpack(data)

        # Retorna o endereço do servidor que confirmou a descoberta.
        if msg and msg[0] == P.MSG_DESCOBERTA_ACK and msg[1] == sessao:
            log(f"Servidor encontrado em {addr}, sessão {sessao}")
            return addr

        log(f"Resposta de descoberta descartada: origem={addr}, mensagem={msg}", prefix="WARNG")

"""
descoberta.py - Subserviço de Descoberta.

  * Servidor (passivo): ao receber DESCOBERTA, registra o cliente na tabela e
    responde em unicast com DESCOBERTA_ACK.
  * Cliente (ativo): envia DESCOBERTA em broadcast até receber resposta.
  * FE (passivo): ao receber DESCOBERTA_FE, responde ao RM com a visão e
    inicia o ingresso dele (envio do estado).
  * RM (ativo): envia DESCOBERTA_FE em multicast até receber a visão.
"""

import socket
import select
import time

import src.protocolo as P
from src.utils import log, calcula_id_servidor

from src.estado import EstadoRecuperado, ResultadoCliente
from src.frontend import VisaoCluster


class DescobertaServidor:
    """Registra clientes que solicitam descoberta e responde com confirmação."""

    def __init__(self, estado, sock):
        self.estado = estado
        self.send = P.make_sender(sock)

    def tratar(self, addr, sessao):
        """Registra o cliente e envia a confirmação para seu endereço."""

        log(f"DESCOBERTA recebida do cliente {addr}, sessão {sessao}")
        self.estado.registrar(addr, sessao)
        log(f"Tentando enviar DESCOBERTA_ACK ao cliente {addr}, sessão {sessao}")
        self.send(P.pack_descoberta_ack(sessao), addr)


def descobrir_servidor(sock, porta, sessao, destino='255.255.255.255', intervalo=1.0):
    """
    Envia mensagens de descoberta até receber uma resposta válida.
    Devolve o endereço IP e a porta do servidor encontrado.
    """

    send = P.make_sender(sock)
    pkt = P.pack_descoberta(sessao)
    sock.settimeout(intervalo)

    tentativa = 0
    log(f"Iniciando descoberta: destino={destino}:{porta}, sessão={sessao}, timeout={intervalo}s")

    while True:
        tentativa += 1
        try:
            log(f"Tentativa {tentativa}: enviando DESCOBERTA para {destino}:{porta}")
            send(pkt, (destino, porta))
        except OSError as exc:
            log(f"Erro ao enviar DESCOBERTA para {destino}:{porta}: {exc}", prefix="WARNG")

        try:
            data, addr = sock.recvfrom(64)
            log(f"Datagrama recebido de {addr}: {len(data)} byte(s)")
        except (socket.timeout, ConnectionResetError, ConnectionRefusedError):
            log(f"Tentativa {tentativa}: timeout aguardando DESCOBERTA_ACK; iniciando nova tentativa")
            continue

        msg = P.unpack(data)

        if msg and msg[0] == P.MSG_DESCOBERTA_ACK and msg[1] == sessao:
            log(f"Servidor encontrado em {addr}, sessão {sessao}")
            return addr

        log(f"Resposta de descoberta descartada: origem={addr}, mensagem={msg}", prefix="WARNG")


# ---------------------------------------------------------------------------
# Lado do frontend
# ---------------------------------------------------------------------------

class DescobertaFrontend:
    """Responde à DESCOBERTA_FE de um RM com a visão e inicia o ingresso dele.

    `sock` deve ser o socket do canal do cluster: o RM guarda a origem do
    datagrama como endereço do FE.
    """

    def __init__(self, frontend):
        self.frontend = frontend

    def tratar(self, addr):
        replica = calcula_id_servidor(addr[0])
        return self.frontend.informar_membro('ingresso', replica)


# ---------------------------------------------------------------------------
# Lado da réplica (RM)
# ---------------------------------------------------------------------------

def aplicar_topologia(estado_local, msg, origem):
    """Instala a visão recebida (descoberta ou multicast)."""

    _, epoca, visao, frontend, replicas = msg
    try:
        nova = VisaoCluster(epoca, visao, frontend, replicas)
    except ValueError:
        log(f"Topologia inválida de {origem}", prefix="WARNG")
        return False
    return estado_local.instalar_visao(nova, origem)


def aplicar_estado(estado_local, msg):
    """Instala a tabela completa. Devolve (epoca, visao, seq) para a
    confirmação de sincronização, ou None se o estado foi rejeitado."""

    _, epoca, visao, seq, soma, tabela = msg
    try:
        recuperado = EstadoRecuperado(
            seq, soma, {k: ResultadoCliente(*v) for k, v in tabela.items()})
        if not estado_local.instalar_estado((epoca, visao), recuperado):
            return None
    except ValueError as exc:
        log(f"Estado do FE rejeitado: {exc}", prefix="WARNG")
        return None
    return (epoca, visao, estado_local.num_reqs)


def descobrir_frontend(socks, porta, estado, enviar_de, destino='224.0.0.1',
                       intervalo=0.3, ao_sincronizar=None, desistir=None):
    """socks: sockets de recepção (ex.: [sock_uc, sock_cl]).
    enviar_de: socket usado para enviar o DESCOBERTA_FE (sock_uc).
    Não altera o modo (bloqueante/timeout) de nenhum socket."""

    send = P.make_sender(enviar_de)
    pkt = P.pack_descoberta_fe()

    meu_id = calcula_id_servidor(enviar_de.getsockname()[0])
    estado.registrar_servidor(meu_id)

    tentativa = 0
    tem_estado = tem_topologia = False
    fe = None
    while True:
        if desistir and desistir():
            log("Descoberta interrompida")
            return None
        tentativa += 1
        try:
            log(f"Tentativa {tentativa}: enviando DESCOBERTA_FE para {destino}:{porta}")
            send(pkt, (destino, porta))
        except OSError as exc:
            log(f"Erro ao enviar DESCOBERTA_FE: {exc}", prefix="WARNG")

        prazo = time.monotonic() + intervalo
        while (restante := prazo - time.monotonic()) > 0:
            if desistir and desistir():
                log("Descoberta interrompida")
                return None
            prontos, _, _ = select.select(socks, [], [], restante)
            for s in prontos:
                try:
                    data, addr = s.recvfrom(65535)   # não bloqueia: select garantiu dados
                except (ConnectionResetError, ConnectionRefusedError):
                    continue
                msg = P.unpack(data)
                if not msg:
                    continue

                # Identificação de mensagens de descoberta de outros RMs
                if msg[0] == P.MSG_DESCOBERTA_FE:
                    outro = calcula_id_servidor(addr[0])
                    if outro != meu_id:
                        estado.registrar_servidor(outro)
                        enviar_de.sendto(P.pack_pares(estado.servidores.keys()), addr)
                        continue
                if msg[0] == P.MSG_PARES:
                    for s in msg[1]:
                        estado.registrar_servidor(s)
                    continue

                elif not tem_estado and msg[0] == P.MSG_ESTADO:
                    conf = aplicar_estado(estado, msg)
                    if conf:
                        tem_estado = True
                        if ao_sincronizar:
                            ao_sincronizar(conf, addr)
                elif not tem_topologia and (msg[0] == P.MSG_DESCOBERTA_FE_ACK
                        and aplicar_topologia(estado, msg, addr)):
                    log(f"Frontend encontrado em {addr}")
                    tem_topologia, fe = (True, addr)

                if tem_estado and tem_topologia:
                    return fe


def ouvir_cluster(sock, estado, parar, ao_sincronizar=None):
    """Thread da réplica: mantém visão e estado atualizados.

    - DESCOBERTA_FE_ACK (multicast/unicast) -> instala a visão.
    - ESTADO (unicast) -> instala a tabela e chama
      ao_sincronizar((epoca, visao, seq), origem), ponto onde o módulo do
      cluster envia a confirmação ao FE.

    `parar` é um threading.Event.
    """

    sock.settimeout(1.0)
    while not parar.is_set():
        try:
            data, addr = sock.recvfrom(65535)
        except (socket.timeout, ConnectionResetError, ConnectionRefusedError):
            continue

        msg = P.unpack(data)
        if not msg:
            continue

        if msg[0] == P.MSG_DESCOBERTA_FE_ACK:
            aplicar_topologia(estado, msg, addr)
        elif msg[0] == P.MSG_ESTADO:
            confirmacao = aplicar_estado(estado, msg)
            if confirmacao and ao_sincronizar:
                ao_sincronizar(confirmacao, addr)

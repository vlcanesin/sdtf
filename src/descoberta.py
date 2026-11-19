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

import src.protocolo as P
from src.utils import log, calcula_id_servidor

from estado import EstadoRecuperado, ResultadoCliente
from frontend import VisaoCluster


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

    def __init__(self, frontend, sock):
        self.frontend = frontend
        self._enviar = sock.sendto   # sem perdas simuladas entre servidores

    def tratar(self, addr):
        visao = self.frontend.visao_atual()
        if visao is None:
            return False                       # FE suspenso: não responde

        replica = calcula_id_servidor(addr[0])
        log(f"DESCOBERTA_FE do servidor {addr} (id={replica})")

        try:
            self._enviar(P.pack_descoberta_fe_ack(visao), addr)
        except OSError as exc:
            log(f"Erro ao responder DESCOBERTA_FE: {exc}", prefix="WARNG")
            return False

        # A visão só muda quando o RM confirmar a sincronização. Aqui o FE
        # apenas envia o estado (preparar_replica -> enviar_estado).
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


def descobrir_frontend(sock, porta, estado, destino='224.0.0.1', intervalo=1.0):
    """Envia DESCOBERTA_FE até receber e instalar a visão.

    Devolve o endereço (ip, porta) do FE. O estado completo chega depois,
    pelo ouvinte do cluster.
    """

    send = P.make_sender(sock)
    pkt = P.pack_descoberta_fe()
    sock.settimeout(intervalo)

    tentativa = 0
    log(f"Iniciando descoberta FE: destino={destino}:{porta}, timeout={intervalo}s")

    while True:
        tentativa += 1
        try:
            log(f"Tentativa {tentativa}: enviando DESCOBERTA_FE para {destino}:{porta}")
            send(pkt, (destino, porta))
        except OSError as exc:
            log(f"Erro ao enviar DESCOBERTA_FE para {destino}:{porta}: {exc}", prefix="WARNG")

        try:
            data, addr = sock.recvfrom(65535)
            log(f"Datagrama recebido de {addr}: {len(data)} byte(s)")
        except (socket.timeout, ConnectionResetError, ConnectionRefusedError):
            log(f"Tentativa {tentativa}: timeout aguardando DESCOBERTA_FE_ACK; nova tentativa")
            continue

        msg = P.unpack(data)

        if (msg and msg[0] == P.MSG_DESCOBERTA_FE_ACK
                and aplicar_topologia(estado, msg, addr)):
            log(f"Frontend encontrado em {addr}")
            return addr

        log(f"Resposta de descoberta descartada: origem={addr}, mensagem={msg}", prefix="WARNG")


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

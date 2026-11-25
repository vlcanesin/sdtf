import os
import socket
import time

import src.cmn.protocolo as P
from src.cluster.eleicao.fsm import FSMEleicao
from src.config import parametros_cluster
from src.utils import log


class Heartbeat:
    """
    Heartbeat em UMA thread com UM socket (o socket multicast).

      - FE: envia hb_fe ao grupo a cada `intervalo`.
      - RM: só escuta. Se ficar `limite` sem receber hb_fe, entra em eleição.
    """

    TAM_RECV = 2048
    TAM_TOKEN = 4

    def __init__(self, fsm, sock, grupo, intervalo=None, tentativas=None,
                 frontend=None, evento=None):
        self.fsm = fsm
        self.frontend = frontend
        self.evento = evento or (lambda *args, **kwargs: None)
        self.sock = sock                    # ligado ao grupo, com IP_ADD_MEMBERSHIP
        self.grupo = grupo                  # (ip_multicast, porta)

        config = parametros_cluster()
        self.intervalo = intervalo if intervalo else config.heartbeat_s
        self.limite = self.intervalo * tentativas if tentativas else \
                      self.intervalo * config.heartbeat_tentativas

        # Identifica este nó dentro do hb_fe, para ignorar o próprio multicast
        self.token = os.urandom(self.TAM_TOKEN)
        log(f"token: {self.token}", prefix="DEBUG")

        self.send = P.make_sender(sock)

        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16 * 1024 * 1024)
        except OSError as exc:
            log(f"Não foi possível ajustar o buffer de recepção: {exc}", prefix="WARNG")

        self.ultimo_vivo = 0.0
        self.rodando = False

    # ------------------------------------------------------------------
    def parar(self):
        self.rodando = False

    # ------------------------------------------------------------------
    def _envia_hb(self):
        self.send(P.pack_hb_fe(self.token), self.grupo)
        log("hb_fe enviado", prefix="TRACE")

    # ------------------------------------------------------------------
    def _trata(self, estado, data, addr, agora):
        msg = P.unpack(data)
        if msg is None or msg[0] != P.MSG_HB_FE or msg[1] == self.token:
            return
        if estado == FSMEleicao.Estado.RM:
            fe = self.frontend() if self.frontend else addr[0]
            if addr[0] == fe:
                self.ultimo_vivo = agora
        elif estado == FSMEleicao.Estado.FE:
            self.evento('outro_frontend', origem=addr[0])
            self.fsm.transicao(inicia_eleicao=True)

    def run(self):
        self.rodando = True
        estado_ant = None
        prox_envio = time.monotonic()
        while self.rodando:
            agora = time.monotonic()
            estado = self.fsm.estado
            if estado != estado_ant:
                estado_ant = estado
                self.ultimo_vivo = prox_envio = agora
            try:
                if estado == FSMEleicao.Estado.FE and agora >= prox_envio:
                    self._envia_hb()
                    prox_envio = agora + self.intervalo
                if (estado == FSMEleicao.Estado.RM
                        and agora - self.ultimo_vivo >= self.limite):
                    self.evento('falha_frontend')
                    self.fsm.transicao(hb_sem_resposta=True)
                    continue
                # O mesmo receptor atende FE, RM e eleição, sem espera ocupada.
                prazo = (prox_envio if estado == FSMEleicao.Estado.FE else
                         self.ultimo_vivo + self.limite)
                espera = min(0.1, max(0.001, prazo - agora))
                if estado == FSMEleicao.Estado.ELEICAO:
                    espera = 0.1
                self.sock.settimeout(espera)
                data, addr = self.sock.recvfrom(self.TAM_RECV)
                self._trata(self.fsm.estado, data, addr, time.monotonic())
            except (socket.timeout, ConnectionResetError, ConnectionRefusedError):
                continue
            except OSError as exc:
                if self.rodando:
                    self.evento('erro_heartbeat', erro=str(exc))
                time.sleep(0.01)

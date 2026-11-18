import os
import socket
import select
import threading
import time
from enum import IntEnum

import src.protocolo as P
from src.utils import log


class FSMEleicao():

    Estado = IntEnum("Estado", [
        "RM",
        "ELEICAO",
        "FE"
    ], start=1)

    def __init__(self):
        self.estado = FSMEleicao.Estado.RM

    def transicao(self, **kwargs):
        if self.estado == FSMEleicao.Estado.RM:
            hb_sem_resposta  = kwargs.get("hb_sem_resposta", False)
            rcv_descoberta_anel = kwargs.get("rcv_descoberta_anel", False)
            if hb_sem_resposta or rcv_descoberta_anel:
                self.estado = FSMEleicao.Estado.ELEICAO
                log("RM -> ELEICAO")

        if self.estado == FSMEleicao.Estado.ELEICAO:
            eleicao_terminou = kwargs.get("eleicao_terminou", False)
            ganhou_eleicao   = kwargs.get("ganhou_eleicao", False)
            if eleicao_terminou:
                if ganhou_eleicao:
                    self.estado = FSMEleicao.Estado.FE
                    log("ELEICAO -> FE")
                else:
                    self. estado = FSMEleicao.Estado.RM
                    log("ELEICAO -> RM")

        if self.estado == FSMEleicao.Estado.FE:
            hb_sem_resposta  = kwargs.get("hb_sem_resposta", False)
            rcv_descoberta_anel = kwargs.get("rcv_descoberta_anel", False)
            hb_outro_fe         = kwargs.get("hb_outro_fe", False)
            if hb_sem_resposta or rcv_descoberta_anel or hb_outro_fe:
                self.estado = FSMEleicao.Estado.ELEICAO
                log("FE -> ELEICAO")

    def trata_mensagem(self, data, addr):
        pass


class Heartbeat:
    """
    Heartbeat em UMA thread com UM socket (o socket multicast).

      - FE: envia hb_fe ao grupo a cada `intervalo`.
            Se receber hb_fe de OUTRO FE, entra em eleição.
      - RM: só escuta. Se ficar `limite` sem receber hb_fe, entra em eleição.
    """

    TAM_RECV = 2048
    TAM_TOKEN = 4

    def __init__(self, fsm, sock, grupo, intervalo=0.5, tentativas=3):
        self.fsm = fsm
        self.sock = sock                    # ligado ao grupo, com IP_ADD_MEMBERSHIP
        self.grupo = grupo                  # (ip_multicast, porta)
        self.intervalo = intervalo
        self.limite = intervalo * tentativas

        # Identifica este nó dentro do hb_fe, para ignorar o próprio multicast
        self.token = os.urandom(self.TAM_TOKEN)
        log(f"token: {self.token}")

        self.send = P.make_sender(sock)

        sock.setblocking(False)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16 * 1024 * 1024)
        except OSError as exc:
            log(f"Não foi possível ajustar o buffer de recepção: {exc}", prefix="WARNG")

        self.ultimo_vivo = 0.0
        self.rodando = False

    def parar(self):
        self.rodando = False

    # ------------------------------------------------------------------
    def _envia_hb(self):
        self.send(P.pack_hb_fe() + self.token, self.grupo)
        log("hb_fe enviado")

    def _esvazia(self):
        """Descarta mensagens acumuladas (velhas)."""
        while True:
            try:
                self.sock.recvfrom(self.TAM_RECV)
            except BlockingIOError:
                break

    # ------------------------------------------------------------------
    def _trata(self, estado, data, addr, agora):
        if not data:
            return

        if data[0] == P.MSG_HB_FE:
            if data.endswith(self.token):
                return                              # meu próprio multicast

            if estado == FSMEleicao.Estado.RM:
                self.ultimo_vivo = agora            # FE vivo
                log(f"Heartbeat recebido de {addr}")

        else:
            self.fsm.trata_mensagem(data, addr)     # eleição e outras

    # ------------------------------------------------------------------
    def run(self):
        log("Começando thread heartbeat")
        self.rodando = True
        agora = time.monotonic()
        estado_ant = None
        prox_envio = agora
        self.ultimo_vivo = agora

        while self.rodando:
            agora = time.monotonic()
            estado = self.fsm.estado

            # Mudou de estado: recomeça os prazos e descarta o que estava na fila
            if estado != estado_ant:
                log(f"estado = {estado}")
                estado_ant = estado
                prox_envio = agora
                self.ultimo_vivo = agora
                self._esvazia()

            # Em eleição: este laço não faz nada
            if estado not in (FSMEleicao.Estado.RM, FSMEleicao.Estado.FE):
                time.sleep(self.intervalo / 5)
                continue

            # --- envio periódico (só o FE envia) ---
            if estado == FSMEleicao.Estado.FE and agora >= prox_envio:
                self._envia_hb()
                prox_envio = agora + self.intervalo

            # --- prazo (só o RM) ---
            if estado == FSMEleicao.Estado.RM and agora - self.ultimo_vivo > self.limite:
                log("RM sem hb_fe: iniciando eleição")
                self.fsm.transicao(hb_sem_resposta=True)
                continue

            # --- espera no socket até o próximo evento ---
            if estado == FSMEleicao.Estado.FE:
                proximo = prox_envio
            else:
                proximo = self.ultimo_vivo + self.limite
            timeout = max(0.001, proximo - agora)

            prontos, _, _ = select.select([self.sock], [], [], timeout)

            for sock in prontos:
                while True:                          # esvazia a fila
                    try:
                        data, addr = sock.recvfrom(self.TAM_RECV)
                    except BlockingIOError:
                        break
                    # Estado lido a cada mensagem
                    self._trata(self.fsm.estado, data, addr, time.monotonic())

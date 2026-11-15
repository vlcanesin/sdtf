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
                time.sleep(1)

        if self.estado == FSMEleicao.Estado.ELEICAO:
            eleicao_terminou = kwargs.get("eleicao_terminou", False)
            ganhou_eleicao   = kwargs.get("ganhou_eleicao", False)
            if eleicao_terminou:
                if ganhou_eleicao:
                    self.estado = FSMEleicao.Estado.FE
                else:
                    self. estado = FSMEleicao.Estado.RM

        if self.estado == FSMEleicao.Estado.FE:
            hb_sem_resposta  = kwargs.get("hb_sem_resposta", False)
            rcv_descoberta_anel = kwargs.get("rcv_descoberta_anel", False)
            hb_outro_fe         = kwargs.get("hb_outro_fe", False)
            if hb_sem_resposta or rcv_descoberta_anel or hb_outro_fe:
                self.estado = FSMEleicao.Estado.ELEICAO
                log("FE -> ELEICAO")
                time.sleep(1)


class Heartbeat:
    """
    Heartbeats de RM e FE em UMA thread, com DOIS sockets:

      sock_mc: só recebe o multicast (hb_fe enviado ao grupo).
      sock_uc: envia tudo (inclusive o hb_fe para o grupo) e recebe
               o unicast (hb_rm, hb_fe_ack, hb_rm_ack).

    Regras:
      - FE: envia hb_fe ao grupo; está "vivo" enquanto receber hb_fe_ack
        ou hb_rm de algum RM.
      - RM: envia hb_rm ao FE conhecido; está "vivo" enquanto receber
        hb_fe (do FE) ou hb_rm_ack (do FE).
      - FE que recebe hb_fe de outro FE entra em eleição.
      - Passou o limite sem sinal de vida: entra em eleição.

    Premissa: um nó por host (o ID deriva do IP).
    """

    TAM_RECV = 2048  # folga para não truncar filas de mensagens maiores

    def __init__(self, fsm, sock_mc, sock_uc, grupo, intervalo=0.5, tentativas=3):
        self.fsm = fsm                      # referência à FSM (lemos fsm.estado sempre)
        self.sock_mc = sock_mc
        self.sock_uc = sock_uc
        self.meu_addr = sock_uc.getsockname()
        self.grupo = grupo                  # (ip_multicast, porta)
        self.intervalo = intervalo          # tempo entre heartbeats enviados
        self.limite = intervalo * tentativas  # sem sinal de vida por este tempo -> eleição

        # Todo envio sai pelo unicast: assim o endereço de origem que o outro
        # lado vê é o do sock_uc, e os acks voltam para o socket certo.
        self.send = P.make_sender(sock_uc)

        for s in (sock_uc, sock_mc):
            # Sockets não bloqueantes: recvfrom levanta BlockingIOError quando a
            # fila está vazia, o que permite esvaziá-la por completo. 
            s.setblocking(False)
            try:
                # Aumenta o buffer de recepção para 16 MiB.
                s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16 * 1024 * 1024)
                log("Solicitado buffer de recepção de 16 MiB")
            except OSError as exc:
                # Continua caso o sistema não permita alterar o buffer.
                log(f"Não foi possível ajustar o buffer de recepção: {exc}", prefix="WARNG")

        self.fe_addr = None         # RM: endereço do FE, aprendido pelo hb_fe
        # self.vivos = {}             # ip -> (instante, tipo) de quem respondeu
        self.ultimo_vivo = 0.0      # instante do último sinal de vida válido
        self.rodando = False

    # ------------------------------------------------------------------
    def parar(self):
        self.rodando = False

    # ------------------------------------------------------------------
    def _envia_hb(self, estado):
        """Envia o heartbeat próprio do estado atual."""
        if estado == FSMEleicao.Estado.FE:
            self.send(P.pack_hb_fe(), self.grupo)        # multicast
        elif self.fe_addr is not None:
            self.send(P.pack_hb_rm(), self.fe_addr)      # unicast ao FE
        # RM sem FE conhecido não envia nada: espera o hb_fe do grupo.

    # ------------------------------------------------------------------
    def _esvazia(self):
        """Descarta tudo o que está nas filas (mensagens velhas)."""
        for s in (self.sock_mc, self.sock_uc):
            while True:
                try:
                    s.recvfrom(self.TAM_RECV)
                except BlockingIOError:
                    break

    # ------------------------------------------------------------------
    def _trata(self, estado, data, addr, agora):
        """Processa UMA mensagem. Pode atualizar self.ultimo_vivo."""
        tipo = data[0]

        # Registra quem mandou sinal de vida (o FE usa para ver quem são os RMs)
        # if tipo in (P.MSG_HB_RM, P.MSG_HB_RM_ACK, P.MSG_HB_FE, P.MSG_HB_FE_ACK):
        #     self.vivos[addr[0]] = (agora, tipo)

        if tipo == P.MSG_HB_FE:
            self.send(P.pack_hb_fe_ack(estado), addr)    # sempre confirma
            if estado == FSMEleicao.Estado.RM:
                self.fe_addr = addr                      # aprende quem é o FE
                self.ultimo_vivo = agora
            elif estado == FSMEleicao.Estado.FE:
                self.fsm.transicao(hb_outro_fe=True)     # dois FEs: conflito

        elif tipo == P.MSG_HB_RM:
            if estado in (FSMEleicao.Estado.RM, FSMEleicao.Estado.FE):
                self.send(P.pack_hb_rm_ack(estado), addr)  # sempre confirma
            if estado == FSMEleicao.Estado.FE:
                self.ultimo_vivo = agora                 # há RM vivo

        elif tipo == P.MSG_HB_FE_ACK:
            if estado == FSMEleicao.Estado.FE:
                if data[1] == FSMEleicao.Estado.RM:
                    self.ultimo_vivo = agora                 # algum RM respondeu
                elif data[1] == FSMEleicao.Estado.FE:
                    self.fsm.transicao(hb_outro_fe=True)  # dois FEs: conflito

        elif tipo == P.MSG_HB_RM_ACK:
            if estado == FSMEleicao.Estado.RM and addr == self.fe_addr:
                self.ultimo_vivo = agora                 # o FE respondeu

        else:
            self.fsm.trata_mensagem(data, addr)          # eleição e outras

    # ------------------------------------------------------------------
    def run(self):
        log("Começando thread heartbeat")
        self.rodando = True
        agora = time.monotonic()                         # monotonic: imune a ajuste de relógio
        estado_ant = None
        prox_envio = agora
        self.ultimo_vivo = agora

        while self.rodando:
            agora = time.monotonic()
            estado = self.fsm.estado
            log(f"estado = {estado}")

            # Mudou de estado (ex.: terminou a eleição): recomeça do zero.
            if estado != estado_ant:
                estado_ant = estado
                prox_envio = agora
                self.ultimo_vivo = agora
                self.fe_addr = None
                # self.vivos.clear()
                self._esvazia()      # heartbeats acumulados estão vencidos

            # Fora de RM/FE (ex.: em eleição): este laço não faz nada.
            if estado not in (FSMEleicao.Estado.RM, FSMEleicao.Estado.FE):
                time.sleep(self.intervalo / 5)
                log("Processo em eleicao")
                continue

            # --- envio periódico ---
            if agora >= prox_envio:
                self._envia_hb(estado)
                log(f"HB enviado por processo de estado {estado}")
                prox_envio = agora + self.intervalo
                # Esquece quem não deu sinal dentro do limite
                # self.vivos = {ip: v for ip, v in self.vivos.items()
                #               if agora - v[0] <= self.limite}

            # --- verificação do prazo ---
            if agora - self.ultimo_vivo > self.limite:
                self.fsm.transicao(hb_sem_resposta=True)
                continue             # o estado muda; os prazos zeram no próximo ciclo

            # --- espera nos DOIS sockets até o próximo evento (envio ou prazo) ---
            proximo = min(prox_envio, self.ultimo_vivo + self.limite)
            timeout = max(0.001, proximo - agora)
            prontos, _, _ = select.select([self.sock_mc, self.sock_uc], [], [], timeout)

            # --- lê TODOS os sockets prontos, esvaziando cada fila ---
            # Cada socket tem a sua fila no kernel: ler do unicast não afeta
            # o multicast. Esvaziar garante que nenhuma fila encha.
            for sock in prontos:
                while True:
                    try:
                        data, addr = sock.recvfrom(self.TAM_RECV)
                    except BlockingIOError:
                        break                            # fila vazia

                    if addr == self.meu_addr:
                        log(f"addr = {addr} igual ao meu endereco")
                        continue                         # ignora o próprio multicast

                    log(f"data: {data}")
                    # Estado lido a cada mensagem: se uma delas disparar eleição,
                    # as seguintes já usam o estado novo.
                    self._trata(self.fsm.estado, data, addr, time.monotonic())

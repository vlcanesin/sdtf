from enum import IntEnum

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


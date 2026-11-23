import threading
import time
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
        self._lock = threading.Lock()

    def transicao(self, **kwargs):
        log(f"transicao({kwargs}) em {self.estado!r}")
        with self._lock:
            if self.estado == FSMEleicao.Estado.RM:
                hb_sem_resposta  = kwargs.get("hb_sem_resposta", False)
                inicia_eleicao = kwargs.get("inicia_eleicao", False)
                if hb_sem_resposta or inicia_eleicao:
                    self.estado = FSMEleicao.Estado.ELEICAO
                    log("RM -> ELEICAO")

            elif self.estado == FSMEleicao.Estado.ELEICAO:
                eleicao_terminou = kwargs.get("eleicao_terminou", False)
                ganhou_eleicao   = kwargs.get("ganhou_eleicao", False)
                if eleicao_terminou:
                    if ganhou_eleicao:
                        self.estado = FSMEleicao.Estado.FE
                        log("ELEICAO -> FE")
                    else:
                        self.estado = FSMEleicao.Estado.RM
                        log("ELEICAO -> RM")

            elif self.estado == FSMEleicao.Estado.FE:
                inicia_eleicao = kwargs.get("inicia_eleicao", False)
                if inicia_eleicao:
                    self.estado = FSMEleicao.Estado.ELEICAO
                    log("FE -> ELEICAO")

"""Respostas e pedidos de recuperação do RM pelo protocolo comum."""
from src.cmn import protocolo as P


class TransporteReplicaUDP:
    def __init__(self, sock):
        self.enviar = P.make_sender(sock)

    def enviar_resposta(self, resposta, destino):
        r = resposta
        self.enviar(P.pack_resposta(r.epoca, r.visao, r.seq, r.replica,
                                   r.num_reqs, r.total_sum), destino)

    def enviar_nack(self, replica, seq, epoca, visao, destino):
        self.enviar(P.pack_nack(replica, seq, epoca, visao), destino)

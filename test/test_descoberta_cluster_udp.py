"""Descoberta real por UDP local, sem heartbeat nem réplica calculadora."""
import socket
import threading
import time
import unittest
from unittest.mock import Mock, patch
from uuid import UUID

from src.cluster.frontend import Frontend, VisaoCluster
from src.cluster.estado import EstadoServidor, EstadoRecuperado, ResultadoCliente
from src.cluster.transporte_frontend import TransporteFrontendUDP, encaminhar_cluster
from src.cmn.descoberta import DescobertaFrontend, descobrir_frontend
from src.cmn import protocolo as P
from src.utils import ip_para_id


class TestDescobertaUDP(unittest.TestCase):
    def exercitar(self, perder=None, reordenar=False):
        fe_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        rm_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(fe_sock.close)
        self.addCleanup(rm_sock.close)
        fe_sock.bind(('127.0.0.1', 0))
        rm_sock.bind(('127.0.0.2', 0))
        fe_sock.settimeout(0.02)
        id_fe, id_rm = ip_para_id('127.0.0.1'), ip_para_id('127.0.0.2')
        perdidos, guardados = set(), []
        def enviar_estado(replica, v, e):
            self.assertEqual(replica, id_rm)
            data = P.pack_estado(v, e)
            if perder == 'estado' and 'estado' not in perdidos:
                perdidos.add('estado')
            elif reordenar:
                guardados.append(data)
            else:
                fe_sock.sendto(data, rm_sock.getsockname())
        def topologia(v):
            if perder == 'topologia' and 'topologia' not in perdidos:
                perdidos.add('topologia')
            else:
                fe_sock.sendto(P.pack_descoberta_fe_ack(v), rm_sock.getsockname())
            for data in guardados:
                fe_sock.sendto(data, rm_sock.getsockname())
            guardados.clear()
        transporte = TransporteFrontendUDP(fe_sock, Mock(), enviar_estado, topologia)
        fe = Frontend(transporte, Mock())
        self.addCleanup(fe.suspender)
        chave = ('127.0.0.1', 4000, UUID(int=123))
        snapshot = EstadoRecuperado(1, 10, {chave: ResultadoCliente(1, 10, 1, 10)})
        fe.ativar(VisaoCluster(1, 1, id_fe, set()), snapshot)
        descoberta = DescobertaFrontend(fe)
        parar, erros = threading.Event(), []
        def receptor():
            while not parar.is_set():
                try:
                    data, addr = fe_sock.recvfrom(65535)
                except socket.timeout:
                    continue
                try:
                    encaminhar_cluster(descoberta, data, addr)
                except Exception as exc:
                    erros.append(exc)
                    return
        t = threading.Thread(target=receptor)
        t.start()
        def encerrar():
            parar.set()
            t.join(2)
        self.addCleanup(encerrar)
        rm = EstadoServidor()
        limite = time.monotonic() + 3
        with patch.dict('os.environ', {'SD_LOSS': '0'}):
            encontrado = descobrir_frontend([rm_sock], fe_sock.getsockname()[1], rm, rm_sock,
                destino='127.0.0.1', intervalo=0.02, desistir=lambda: time.monotonic() >= limite)
        self.assertEqual(encontrado, fe_sock.getsockname())
        self.assertFalse(erros)
        self.assertEqual(rm.visao, fe.dados.visao)
        self.assertEqual(rm.visao.visao, 2)
        self.assertEqual(rm.visao.replicas, {id_rm})
        self.assertEqual((rm.num_reqs, rm.total_sum), (1, 10))
        self.assertEqual(rm.resultado(chave), snapshot.clientes[chave])

    def test_ingresso_sem_confirmacao_adicional(self):
        self.exercitar()

    def test_estado_perdido_recuperado_na_redescoberta(self):
        self.exercitar(perder='estado')

    def test_topologia_perdida_recuperada_na_redescoberta(self):
        self.exercitar(perder='topologia')

    def test_topologia_chega_antes_do_estado(self):
        self.exercitar(reordenar=True)

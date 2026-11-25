"""Cliente/FE/RM por UDP; a aplicação da soma no RM ainda é simulada."""
import socket
import threading
import time
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from src.cluster.estado import EstadoServidor
from src.cluster.frontend import ConfigFrontend, Frontend, Operacao, VisaoCluster
from src.cluster.transporte_frontend import (
    TransporteFrontendUDP, encaminhar_cliente, encaminhar_cluster,
    enviar_estado_unicast, enviar_operacao_multicast,
)
from src.cmn.descoberta import DescobertaFrontend, aplicar_estado
from src.cmn import protocolo as P
from src.utils import ip_para_id
from simulador_cluster import ReplicaSimulada


class TestTransporteClusterUDP(unittest.TestCase):
    def setUp(self):
        patcher = patch.dict('os.environ', {'SD_LOSS': '0'})
        patcher.start()
        self.addCleanup(patcher.stop)
        self.socks = []
        def criar(ip):
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.socks.append(sock)
            sock.bind((ip, 0))
            sock.settimeout(1)
            return sock
        self.addCleanup(lambda: [s.close() for s in self.socks])
        self.externo = criar('127.0.0.1')
        self.cluster = criar('127.0.0.1')
        self.rm = criar('127.0.0.2')
        self.cliente = criar('127.0.0.1')
        self.id_rm = ip_para_id('127.0.0.2')
        self.sessao = uuid4()
        self.replica = ReplicaSimulada(self.id_rm)
        transporte = TransporteFrontendUDP(
            self.externo,
            enviar_operacao_multicast(self.cluster, self.rm.getsockname()),
            enviar_estado_unicast(self.cluster, lambda _: self.rm.getsockname()),
            Mock())
        self.fe = Frontend(transporte, Mock(),
                           ConfigFrontend(retransmissao=0.02, timeout_resposta=1))
        self.fe.ativar(VisaoCluster(1, 1, ip_para_id('127.0.0.1'), {self.id_rm}))
        self.descoberta = DescobertaFrontend(self.fe)
        self.parar, self.erros = threading.Event(), []
        self.threads = []
        for sock, alvo in ((self.externo, lambda d, a: encaminhar_cliente(self.fe, d, a)),
                           (self.cluster, lambda d, a: encaminhar_cluster(self.descoberta, d, a))):
            sock.settimeout(0.02)
            t = threading.Thread(target=self.receptor, args=(sock, alvo))
            self.threads.append(t)
            t.start()
        self.addCleanup(self.encerrar)

    def receptor(self, sock, alvo):
        while not self.parar.is_set():
            try:
                data, addr = sock.recvfrom(65535)
            except socket.timeout:
                continue
            try:
                alvo(data, addr)
            except Exception as exc:
                self.erros.append(exc)
                return

    def encerrar(self):
        self.parar.set()
        for t in self.threads:
            t.join(2)
        self.fe.suspender()
        self.assertFalse(self.erros + self.fe.erros)

    def pedido(self, id_req=1, valor=10):
        self.cliente.sendto(P.pack_requisicao(self.sessao, id_req, valor),
                            self.externo.getsockname())

    def receber(self, sock, tipo, seq=None):
        prazo = time.monotonic() + 2
        while time.monotonic() < prazo:
            data, addr = sock.recvfrom(65535)
            msg = P.unpack(data)
            if msg and msg[0] == tipo and (seq is None or msg[3] == seq):
                return msg, addr
        self.fail(f'Não recebeu mensagem {tipo}')

    def operacao(self, seq=1):
        msg, addr = self.receber(self.rm, P.MSG_OPERACAO, seq)
        self.assertEqual(addr, self.cluster.getsockname())
        return Operacao(*msg[1:])

    def responder(self, op):
        for r in self.replica.receber(op):
            self.rm.sendto(P.pack_resposta(r.epoca, r.visao, r.seq, r.replica,
                                          r.num_reqs, r.total_sum), self.cluster.getsockname())

    def ack(self, id_req=1, soma=10):
        msg, addr = self.receber(self.cliente, P.MSG_ACK)
        self.assertEqual(addr, self.externo.getsockname())
        self.assertEqual(msg, (P.MSG_ACK, self.sessao, id_req, id_req, soma))

    def test_fluxo_completo_e_pedido_repetido_sem_nova_soma(self):
        self.pedido()
        op = self.operacao()
        self.responder(op)
        self.ack()
        self.pedido()
        self.ack()
        self.assertEqual(self.replica.prefixos, [(1, 10)])
        self.assertEqual(self.fe.estado().seq, 1)

    def test_snapshot_no_limite_por_udp_preserva_todas_as_sessoes(self):
        from src.cluster.estado import ResultadoCliente
        # Exercita o transporte real inclusive no maior snapshot que cabe.
        for n in (1, P.MAX_CLIENTES_ESTADO):
            with self.subTest(sessoes=n):
                estado = EstadoServidor()
                for i in range(1, n + 1):
                    estado.confirmar(('127.0.0.1', 5000, uuid4()),
                                     ResultadoCliente(1, 1, i, i))
                visao = VisaoCluster(1, 1, ip_para_id('127.0.0.1'), {self.id_rm})
                enviar_estado_unicast(self.cluster, lambda _: self.rm.getsockname())(
                    self.id_rm, visao, estado.snapshot())
                msg, _ = self.receber(self.rm, P.MSG_ESTADO)
                destino = EstadoServidor()
                destino.instalar_visao(visao, self.cluster.getsockname())
                self.assertEqual(aplicar_estado(destino, msg), (1, 1, n))
                self.assertEqual(destino.snapshot(), estado.snapshot())

    def test_operacao_perdida_e_reenviada_com_mesma_identidade(self):
        self.pedido()
        perdida = self.operacao()
        repetida = self.operacao()
        self.assertEqual(perdida, repetida)
        self.responder(repetida)
        self.ack()

    def test_resposta_perdida_nao_repete_aplicacao(self):
        self.pedido()
        op = self.operacao()
        self.replica.receber(op)  # Aplica e descarta a primeira resposta.
        repetida = self.operacao()
        self.assertEqual(repetida, op)
        self.responder(repetida)
        self.ack()
        self.assertEqual(self.replica.prefixos, [(1, 10)])

    def test_nack_recupera_estado_e_deduplicacao_antes_de_continuar(self):
        self.pedido()
        self.responder(self.operacao())
        self.ack()
        self.pedido(2, 7)
        op = self.operacao(2)
        self.rm.sendto(P.pack_nack(self.id_rm, 0, 1, 1), self.cluster.getsockname())
        msg, addr = self.receber(self.rm, P.MSG_ESTADO)
        self.assertEqual(addr, self.cluster.getsockname())
        recuperado = EstadoServidor()
        self.assertEqual(aplicar_estado(recuperado, msg), (1, 1, 1))
        self.assertEqual(recuperado.resultado((*self.cliente.getsockname(), self.sessao)).id_req, 1)
        self.replica = ReplicaSimulada(self.id_rm)
        self.replica.recuperar(recuperado.snapshot())
        self.responder(op)
        self.ack(2, 17)
        self.assertEqual((self.fe.estado().seq, self.replica.seq, self.replica.soma), (2, 2, 17))

    def test_voto_de_origem_errada_nao_confirma_pedido(self):
        self.pedido()
        op = self.operacao()
        # O cliente tenta declarar o ID do RM, mas usa outro IP de origem.
        self.cliente.sendto(P.pack_resposta(1, 1, 1, self.id_rm, 1, 999),
                            self.cluster.getsockname())
        self.cliente.settimeout(0.06)
        with self.assertRaises(socket.timeout):
            self.cliente.recvfrom(65535)
        self.cliente.settimeout(1)
        self.responder(op)
        self.ack()

    def test_envio_multicast_real_em_loopback(self):
        grupo = '239.255.42.42'
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as receptor:
            receptor.bind(('', 0))
            receptor.settimeout(1)
            receptor.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP,
                                socket.inet_aton(grupo) + socket.inet_aton('127.0.0.1'))
            self.cluster.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF,
                                    socket.inet_aton('127.0.0.1'))
            self.cluster.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
            op = Operacao(1, 1, 1, self.cliente.getsockname(), self.sessao, 1, 10)
            enviar = enviar_operacao_multicast(self.cluster, (grupo, receptor.getsockname()[1]))
            enviar(op)
            msg, _ = self.receber(receptor, P.MSG_OPERACAO)
            self.assertEqual(Operacao(*msg[1:]), op)

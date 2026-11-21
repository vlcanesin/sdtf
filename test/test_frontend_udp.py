"""UDP real no canal externo; replicação e promoção controladas pelo teste."""
from pathlib import Path
import socket
import sys
import threading
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.cluster.frontend import Frontend, ConfigFrontend, VisaoCluster, EstadoRecuperado
from src.cluster.transporte_frontend import TransporteFrontendUDP, encaminhar_cliente
from src.cmn.processamento import ProcessamentoCliente
from src.cmn.descoberta import descobrir_servidor
from simulador_cluster import ReplicaSimulada


class ServidorTeste:
    def __init__(self, replicas, epoca, estado, perder_ack=False, perder_operacao=False):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(('127.0.0.1', 0))
        self.sock.settimeout(0.05)
        self.addr = self.sock.getsockname()
        self.parar = threading.Event()
        self.recebida = threading.Event()
        self.erros = []
        transporte = TransporteFrontendUDP(self.sock, self.operacao, lambda *args: None,
                                          lambda *args: None)
        self.replicas = replicas
        self.perder_operacao = perder_operacao
        self.fe = Frontend(transporte, Mock(), ConfigFrontend(retransmissao=0.02))
        self.fe.ativar(VisaoCluster(epoca, 1, 9, {1, 2, 3}), estado)
        if perder_ack:
            def descartar(*args):
                self.recebida.set()
            transporte.enviar_ack = descartar
        self.thread = threading.Thread(target=self.run, name='teste-udp-fe')
        self.thread.start()

    def operacao(self, op):
        if self.perder_operacao:
            self.recebida.set()
            return
        for replica in self.replicas:
            for r in replica.receber(op):
                self.fe.receber_resposta(r)

    def run(self):
        while not self.parar.is_set():
            try:
                dados, origem = self.sock.recvfrom(65535)
            except socket.timeout:
                continue
            try:
                encaminhar_cliente(self.fe, dados, origem)
            except Exception as exc:
                self.erros.append(exc)
                return

    def fechar(self):
        self.parar.set()
        self.thread.join(2)
        self.fe.suspender()
        self.sock.close()


class TestFrontendUDP(unittest.TestCase):
    def setUp(self):
        patcher = patch.dict('os.environ', {'SD_LOSS': '0'})
        patcher.start()
        self.addCleanup(patcher.stop)
        patcher = patch('src.cmn.protocolo.log')
        patcher.start()
        self.addCleanup(patcher.stop)
        patcher = patch('src.cmn.descoberta.log')
        patcher.start()
        self.addCleanup(patcher.stop)
        patcher = patch('src.cmn.processamento.log')
        patcher.start()
        self.addCleanup(patcher.stop)

    def exercitar_failover(self, antes_de_aplicar):
        replicas = [ReplicaSimulada(i) for i in (1, 2, 3)]
        antigo = ServidorTeste(replicas, 1, EstadoRecuperado(0, 0, {}),
                               perder_ack=True, perder_operacao=antes_de_aplicar)
        self.addCleanup(antigo.fechar)
        destino = [antigo.addr]
        sessao = uuid4()
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(sock.close)
        sock.bind(('127.0.0.1', 0))
        porta_cliente = sock.getsockname()[1]
        ui = Mock()
        def descobrir():
            ip, porta = destino[0]
            return descobrir_servidor(sock, porta, sessao, ip, intervalo=0.05)
        primeiro = descobrir()
        cliente = ProcessamentoCliente(sock, primeiro, ui, sessao, timeout=0.1,
                                       redescobrir=descobrir)
        concluido = threading.Event()
        erros = []
        def enviar():
            try:
                cliente.enviar(10)
            except Exception as exc:
                erros.append(exc)
            finally:
                concluido.set()
        thread = threading.Thread(target=enviar, daemon=True)
        thread.start()
        self.assertTrue(antigo.recebida.wait(2))
        antigo.fe.suspender()
        novo = ServidorTeste(replicas, 2, replicas[0].snapshot())
        self.addCleanup(novo.fechar)
        destino[0] = novo.addr
        self.assertTrue(concluido.wait(5), 'Cliente não retomou após troca de FE')
        thread.join(1)
        self.assertFalse(erros)
        self.assertFalse(antigo.erros + novo.erros + antigo.fe.erros + novo.fe.erros)
        self.assertEqual(cliente.proximo_id, 2)
        self.assertEqual(cliente.sessao, sessao)
        self.assertEqual(sock.getsockname()[1], porta_cliente)
        self.assertEqual(novo.fe.estado().seq, 1)
        self.assertEqual(novo.fe.estado().total_sum, 10)
        self.assertEqual([r.soma for r in replicas], [10, 10, 10])
        ui.novo_frontend.assert_called_once_with(antigo.addr, novo.addr)
        ui.resposta.assert_called_once_with(novo.addr[0], 1, 10, 1, 10)

    def test_queda_antes_da_aplicacao(self):
        self.exercitar_failover(True)

    def test_queda_apos_quorum_antes_do_ack(self):
        self.exercitar_failover(False)


if __name__ == '__main__':
    unittest.main()

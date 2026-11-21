"""Failover do cliente com relógio e datagramas controlados."""
from pathlib import Path
import socket
import sys
import unittest
from unittest.mock import Mock, patch
from uuid import UUID

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import src.cmn.protocolo as P
from src.cmn.processamento import ProcessamentoCliente


class TestClienteFailover(unittest.TestCase):
    def setUp(self):
        self.addCleanup(patch.stopall)
        patch('src.cmn.protocolo.log').start()
        patch('src.cmn.processamento.log').start()
        patch.dict('os.environ', {'SD_LOSS': '0'}).start()
        self.sock, self.ui = Mock(), Mock()
        self.a, self.b = ('127.0.0.1', 4000), ('127.0.0.2', 4000)
        self.sessao = UUID(int=123)
        self.ack = P.pack_ack(self.sessao, 1, 1, 10)

    def test_tres_timeouts_redescobrem_preservando_pedido(self):
        self.sock.recvfrom.side_effect = [socket.timeout()] * 3 + [(self.ack, self.a), (self.ack, self.b)]
        descobrir = Mock(return_value=self.b)
        p = ProcessamentoCliente(self.sock, self.a, self.ui, self.sessao, redescobrir=descobrir)
        p.enviar(10)
        descobrir.assert_called_once_with()
        pacotes = [c.args[0] for c in self.sock.sendto.call_args_list]
        self.assertEqual(len(set(pacotes)), 1)
        self.assertEqual(P.unpack(pacotes[0]), (3, self.sessao, 1, 10))
        self.assertEqual(self.sock.sendto.call_args.args[1], self.b)
        self.ui.novo_frontend.assert_called_once_with(self.a, self.b)
        self.ui.resposta.assert_called_once_with(self.b[0], 1, 10, 1, 10)

    def test_trafego_irrelevante_nao_renova_prazo(self):
        tempo = [0.0]
        def receber(_):
            tempo[0] += 0.02
            if self.sock.sendto.call_count == 1:
                return b'invalido', self.a
            return self.ack, self.a
        self.sock.recvfrom.side_effect = receber
        p = ProcessamentoCliente(self.sock, self.a, self.ui, self.sessao,
                                 timeout=0.05, relogio=lambda: tempo[0])
        p.enviar(10)
        self.assertEqual(self.sock.sendto.call_count, 2)
        self.ui.timeout.assert_called_once()

    def test_aviso_nao_aceita_endereco_sem_redescoberta(self):
        self.sock.recvfrom.side_effect = [(b'aviso', ('127.0.0.9', 4000)), (self.ack, self.b)]
        descobrir = Mock(return_value=self.b)
        p = ProcessamentoCliente(self.sock, self.a, self.ui, self.sessao,
                                 redescobrir=descobrir,
                                 aviso_novo_frontend=lambda data, addr: data == b'aviso')
        p.enviar(10)
        descobrir.assert_called_once()
        self.assertEqual(p.servidor, self.b)

    def test_aviso_antes_do_envio(self):
        self.sock.recvfrom.return_value = self.ack, self.b
        p = ProcessamentoCliente(self.sock, self.a, self.ui, self.sessao,
                                 redescobrir=lambda: self.b)
        p.avisar_novo_frontend()
        p.enviar(10)
        self.assertEqual(self.sock.sendto.call_args.args[1], self.b)

    def test_icmp_de_lider_caido_nao_encerra_cliente(self):
        self.sock.recvfrom.side_effect = [ConnectionResetError()] * 3 + [(self.ack, self.b)]
        p = ProcessamentoCliente(self.sock, self.a, self.ui, self.sessao,
                                 redescobrir=lambda: self.b)
        p.enviar(10)
        self.assertEqual(p.proximo_id, 2)

    def test_timeout_invalido(self):
        for timeout in (0, -1, float('nan'), float('inf')):
            with self.assertRaises(ValueError):
                ProcessamentoCliente(self.sock, self.a, self.ui, self.sessao, timeout)


if __name__ == '__main__':
    unittest.main()

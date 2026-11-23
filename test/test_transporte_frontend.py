"""Contrato entre os pacotes do cluster e os métodos do FE."""
import unittest
from unittest.mock import Mock, patch
from uuid import UUID

from src.cluster.frontend import Operacao, RespostaReplica
from src.cluster.transporte_frontend import encaminhar_cluster, enviar_operacao_multicast
from src.cmn import protocolo as P
from src.utils import ip_para_id


class TestTransporteFrontend(unittest.TestCase):
    def setUp(self):
        self.descoberta = Mock()
        self.origem = ('127.0.0.2', 5000)
        self.replica = ip_para_id(self.origem[0])

    def test_encaminha_voto_com_campos_do_protocolo(self):
        pkt = P.pack_resposta(2, 3, 4, self.replica, 4, 90)
        encaminhar_cluster(self.descoberta, pkt, self.origem)
        self.descoberta.frontend.receber_resposta.assert_called_once_with(
            RespostaReplica(2, 3, 4, self.replica, 4, 90))

    def test_encaminha_nack_com_ultima_sequencia_aplicada(self):
        pkt = P.pack_nack(self.replica, 4, 2, 3)
        encaminhar_cluster(self.descoberta, pkt, self.origem)
        self.descoberta.frontend.receber_nack.assert_called_once_with(self.replica, 4, 2, 3)

    def test_recusa_identidade_diferente_do_ip_para_voto_e_nack(self):
        for pkt in (P.pack_resposta(2, 3, 4, self.replica + 1, 4, 90),
                    P.pack_nack(self.replica + 1, 4, 2, 3)):
            self.assertFalse(encaminhar_cluster(self.descoberta, pkt, self.origem))
        self.assertFalse(self.descoberta.frontend.mock_calls)

    def test_descoberta_continua_usando_a_mesma_interface(self):
        encaminhar_cluster(self.descoberta, P.pack_descoberta_fe(), self.origem)
        self.descoberta.tratar.assert_called_once_with(self.origem)

    def test_pacotes_invalidos_e_de_outros_servicos_nao_chegam_ao_fe(self):
        for pkt in (b'', b'\xff', P.pack_nack(self.replica, 4, 2, 3)[:-1]):
            self.assertEqual(encaminhar_cluster(self.descoberta, pkt, self.origem), 'invalida')
        self.assertEqual(encaminhar_cluster(self.descoberta, P.pack_hb_fe(), self.origem),
                         'inesperada')
        self.assertFalse(self.descoberta.mock_calls)

    def test_envio_usa_codec_comum_e_nao_esconde_falha_local(self):
        sock = Mock()
        op = Operacao(2, 3, 4, ('127.0.0.1', 4000), UUID(int=12), 1, 90)
        destino = ('239.10.10.10', 5000)
        with patch.dict('os.environ', {'SD_LOSS': '0'}):
            enviar = enviar_operacao_multicast(sock, destino)
        enviar(op)
        pkt, addr = sock.sendto.call_args.args
        self.assertEqual(addr, destino)
        self.assertEqual(P.unpack(pkt),
                         (P.MSG_OPERACAO, 2, 3, 4, op.cliente, op.sessao, 1, 90))
        sock.sendto.side_effect = OSError('envio indisponível')
        with self.assertRaises(OSError):
            enviar(op)

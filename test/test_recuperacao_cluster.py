"""Política conservadora após eleição: só estados iguais permitem retomar."""
from dataclasses import replace
import unittest
from unittest.mock import Mock
from uuid import UUID

from src.cluster.estado import EstadoServidor, EstadoRecuperado, ResultadoCliente
from src.cluster.frontend import VisaoCluster
from src.cluster.eleicao.fsm import FSMEleicao
from src.cluster.eleicao.heartbeat import Heartbeat
from src.cluster.no import NoCluster
from src.cluster.replica_manager import ReplicaManager
from src.config import ConfigCluster
from src.cmn import protocolo as P
from src.utils import ip_para_id


LIDER, RM = ip_para_id('127.0.0.3'), ip_para_id('127.0.0.2')


class TestRecuperacaoCluster(unittest.TestCase):
    def setUp(self):
        # Isola a decisão de recuperação do transporte, testado por processos.
        self.no = no = NoCluster.__new__(NoCluster)
        no.id, no.porta = LIDER, 4001
        no.config = ConfigCluster()
        no.ui, no.fe, no.rm = Mock(), Mock(), Mock()
        no.anel = Mock(ativa=False)
        no.fe.visao_atual.return_value = None
        no.estado = EstadoServidor()
        no.estado.instalar_visao(VisaoCluster(1, 1, RM, {LIDER}))
        no.fsm = FSMEleicao()
        no.fsm.transicao(inicia_eleicao=True)
        no._em_eleicao = True
        no._resultado = (2, LIDER, frozenset({LIDER, RM}))
        no._snapshots = {LIDER: no.estado.snapshot()}
        no._consulta, no._prazo_sync = 0, 1
        no.enviar = Mock()

    def test_falta_resposta_bloqueia_e_repete_consulta(self):
        no = self.no
        no._sincronizar(0)
        self.assertEqual(P.unpack(no.enviar.call_args.args[0]),
                         (P.MSG_CONSULTA_ESTADO, 2, LIDER))
        no._sincronizar(1)
        no.fe.ativar.assert_not_called()
        no.ui.evento.assert_called_with('sincronizacao_bloqueada', motivo='respostas_ausentes')
        enviados = no.enviar.call_count
        no._sincronizar(1.5)
        self.assertEqual(no.enviar.call_count, enviados)
        no._sincronizar(2)
        self.assertGreater(no.enviar.call_count, enviados)

    def test_prefixos_diferentes_nao_sao_instalados_nem_descartados(self):
        no = self.no
        chave = ('127.0.0.1', 5000, UUID(int=1))
        no._snapshots[RM] = EstadoRecuperado(1, 7, {chave: ResultadoCliente(1, 7, 1, 7)})
        no._sincronizar(0)
        no.fe.ativar.assert_not_called()
        no._sincronizar(1)
        no.ui.evento.assert_called_with('sincronizacao_bloqueada', motivo='estados_divergentes')
        self.assertEqual(no.estado.num_reqs, 0)
        self.assertEqual(no._resultado[2], {LIDER, RM})

    def test_estados_iguais_ativam_fe_sem_preinstalar_nova_visao(self):
        no = self.no
        no._snapshots[RM] = EstadoRecuperado(0, 0, {})
        no._sincronizar(0)
        v, e = no.fe.ativar.call_args.args
        self.assertEqual((v.epoca, v.visao, v.frontend, v.replicas), (2, 1, LIDER, {RM}))
        self.assertEqual(no.estado.visao.epoca, 1)
        self.assertEqual(no.fsm.estado, FSMEleicao.Estado.FE)
        self.assertIsNone(no._resultado)

    def test_resposta_de_consulta_exige_epoca_participante_e_revisao_zero(self):
        no = self.no
        v = VisaoCluster(2, 0, LIDER, {RM})
        msg = P.unpack(P.pack_estado(v, EstadoRecuperado(0, 0, {})))
        for origem in [('127.0.0.1', 4001), ('127.0.0.2', 9999)]:
            no._receber_estado(msg, origem)
            self.assertNotIn(RM, no._snapshots)
        no._receber_estado((msg[0], 1, *msg[2:]), ('127.0.0.2', 4001))
        self.assertNotIn(RM, no._snapshots)
        no._receber_estado(msg, ('127.0.0.2', 4001))
        self.assertIn(RM, no._snapshots)

    def test_falha_publicacao_nao_reabre_ativacao_do_fe(self):
        no = self.no
        no._snapshots[RM] = EstadoRecuperado(0, 0, {})
        no.fe.transporte.propagar_topologia.side_effect = OSError('rede')
        with self.assertRaises(OSError):
            no._sincronizar(0)
        self.assertEqual(no.fsm.estado, FSMEleicao.Estado.FE)
        self.assertIsNone(no._resultado)
        self.assertTrue(no._descoberto)

    def test_consulta_so_e_respondida_ao_lider_da_eleicao(self):
        no = self.no
        no.id = RM
        msg = P.unpack(P.pack_consulta_estado(2, LIDER))
        no._receber_consulta(msg, ('127.0.0.1', 4001))
        no.enviar.assert_not_called()
        no._receber_consulta(msg, ('127.0.0.3', 4001))
        resposta = P.unpack(no.enviar.call_args.args[0])
        self.assertEqual(resposta[:5], (P.MSG_ESTADO, 2, 0, 0, 0))

    def test_pacote_antigo_nao_reabre_rm_durante_eleicao(self):
        no = self.no
        no._resultado = None
        no._receber_topologia((P.MSG_TOPOLOGIA, 1, 2, RM,
                               ((LIDER, True), (RM, True))), ('127.0.0.2', 4001))
        no.rm.atualizar_topologia.assert_not_called()
        self.assertEqual(no.fsm.estado, FSMEleicao.Estado.ELEICAO)

    def test_codec_consulta_rejeita_truncamento_e_preserva_ids(self):
        pkt = P.pack_consulta_estado(9, LIDER)
        self.assertIsNone(P.unpack(pkt[:-1]))
        self.assertEqual(P.unpack(pkt), (P.MSG_CONSULTA_ESTADO, 9, LIDER))
        self.assertEqual(int(P.MSG_TOPOLOGIA), 15)
        self.assertEqual(int(P.MSG_CONSULTA_ESTADO), 16)

    def test_entrada_repetida_na_eleicao_nao_conclui_fsm(self):
        self.no.fsm.transicao(inicia_eleicao=True)
        self.assertEqual(self.no.fsm.estado, FSMEleicao.Estado.ELEICAO)


class TestHeartbeatIntegrado(unittest.TestCase):
    def test_rm_ignora_origem_diferente_do_fe(self):
        fsm = FSMEleicao()
        hb = Heartbeat(fsm, Mock(), ('239.1.1.1', 4002), frontend=lambda: '127.0.0.3')
        pkt = P.pack_hb_fe(b'outro')
        hb._trata(fsm.estado, pkt, ('127.0.0.1', 4002), 10)
        self.assertEqual(hb.ultimo_vivo, 0)
        hb._trata(fsm.estado, pkt, ('127.0.0.3', 4002), 11)
        self.assertEqual(hb.ultimo_vivo, 11)

    def test_fe_detecta_outro_fe_e_ignora_proprio_token(self):
        fsm = FSMEleicao()
        fsm.transicao(inicia_eleicao=True)
        fsm.transicao(eleicao_terminou=True, ganhou_eleicao=True)
        hb = Heartbeat(fsm, Mock(), ('239.1.1.1', 4002))
        hb._trata(fsm.estado, P.pack_hb_fe(hb.token), ('127.0.0.3', 4002), 10)
        self.assertEqual(fsm.estado, FSMEleicao.Estado.FE)
        hb._trata(fsm.estado, P.pack_hb_fe(b'outro'), ('127.0.0.2', 4002), 11)
        self.assertEqual(fsm.estado, FSMEleicao.Estado.ELEICAO)


class TestDescobertaRMReal(unittest.TestCase):
    def setUp(self):
        self.no = no = NoCluster.__new__(NoCluster)
        no.id, no.porta = RM, 4001
        no.config = ConfigCluster()
        no.estado = EstadoServidor()
        no.ui, no.fe = Mock(), Mock()
        no.fe.visao_atual.return_value = None
        no.anel = Mock(ativa=False)
        no.fsm = FSMEleicao()
        no.fsm.transicao(inicia_eleicao=True)
        no._em_eleicao = no._descoberto = False
        no._resultado = no._estado_recebido = no._topologia_recebida = None
        no.conhecidos = set()
        no.rm = ReplicaManager(RM, no.estado, Mock(), Mock())
        self.addCleanup(no.rm.suspender)
        self.visao = VisaoCluster(2, 1, LIDER, {RM})
        chave = ('127.0.0.1', 5000, UUID(int=1))
        estado = EstadoRecuperado(1, 7, {chave: ResultadoCliente(1, 7, 1, 7)})
        self.msg_estado = P.unpack(P.pack_estado(self.visao, estado))
        self.msg_topologia = P.unpack(P.pack_topologia(2, 1, LIDER, self.visao.servidores))
        self.origem = ('127.0.0.3', 4001)

    def test_estado_antes_da_topologia_so_instala_apos_validar_origem(self):
        no = self.no
        no._receber_estado(self.msg_estado, self.origem)
        self.assertFalse(no.rm.ativo)
        self.assertEqual(no.estado.num_reqs, 0)
        no._receber_topologia(self.msg_topologia, self.origem)
        self.assertTrue(no.rm.ativo)
        self.assertEqual(no.estado.total_sum, 7)
        self.assertEqual(no.fsm.estado, FSMEleicao.Estado.RM)

    def test_topologia_antes_do_estado_e_repeticao_apos_perda(self):
        no = self.no
        no._receber_topologia(self.msg_topologia, self.origem)
        no._receber_topologia(self.msg_topologia, self.origem)
        self.assertFalse(no.rm.ativo)
        no._receber_estado(self.msg_estado, self.origem)
        self.assertTrue(no.rm.ativo)
        no._receber_estado(self.msg_estado, self.origem)
        self.assertEqual(no.estado.num_reqs, 1)

    def test_snapshot_de_outra_origem_nao_e_instalado(self):
        no = self.no
        no._receber_estado(self.msg_estado, ('127.0.0.9', 4001))
        no._receber_topologia(self.msg_topologia, self.origem)
        self.assertFalse(no.rm.ativo)
        self.assertEqual(no.estado.num_reqs, 0)
        no._receber_estado(self.msg_estado, self.origem)
        self.assertTrue(no.rm.ativo)

    def test_remocao_exige_nova_descoberta_para_ativar(self):
        no = self.no
        no._receber_topologia(self.msg_topologia, self.origem)
        no._receber_estado(self.msg_estado, self.origem)
        no._receber_topologia(P.unpack(P.pack_topologia(
            2, 2, LIDER, {LIDER: True, RM: False})), self.origem)
        self.assertFalse(no.rm.ativo)
        self.assertFalse(no._descoberto)
        # Topologia de retorno sem estado correspondente não basta.
        no._receber_topologia(P.unpack(P.pack_topologia(
            2, 3, LIDER, {LIDER: True, RM: True})), self.origem)
        self.assertFalse(no.rm.ativo)
        estado = no.estado.snapshot()
        no._receber_estado(P.unpack(P.pack_estado(
            replace(self.visao, visao=3), estado)), self.origem)
        self.assertTrue(no.rm.ativo)

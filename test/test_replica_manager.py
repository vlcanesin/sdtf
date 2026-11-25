"""Ordenação e recuperação do RM real, sem sockets."""
from dataclasses import replace
import threading
import unittest
from unittest.mock import Mock
from uuid import UUID

from src.cluster.estado import EstadoServidor, EstadoRecuperado, ResultadoCliente
from src.cluster.frontend import Operacao, VisaoCluster, Frontend, ConfigFrontend
from src.cluster.no import estados_iguais
from src.cluster.replica_manager import ReplicaManager
from src.config import ConfigCluster, parametros_cluster
from src.utils import ip_para_id


FE, RM = ip_para_id('127.0.0.9'), ip_para_id('127.0.0.2')
ORIGEM = ('127.0.0.9', 4001)


class TestReplicaManager(unittest.TestCase):
    def setUp(self):
        self.estado = EstadoServidor()
        self.visao = VisaoCluster(1, 1, FE, {RM})
        self.estado.instalar_visao(self.visao, ORIGEM)
        self.transporte = Mock()
        self.agora = 0
        self.rm = ReplicaManager(RM, self.estado, self.transporte, Mock(),
                                 ConfigCluster(rm_max_pendentes=2), lambda: self.agora)
        self.rm.ativar()
        self.addCleanup(self.rm.suspender)

    def op(self, seq, valor=7, sessao=None, id_req=1, **campos):
        op = Operacao(1, 1, seq, ('127.0.0.10', 5000),
                      sessao or UUID(int=seq), id_req, valor)
        return replace(op, **campos)

    def receber(self, op):
        return self.rm.receber_operacao(op, ORIGEM)

    def aguardar(self, seq):
        with self.rm._cond:
            self.assertTrue(self.rm._cond.wait_for(
                lambda: self.estado.num_reqs == seq and not self.rm._threads, 2))
        self.assertFalse(self.rm.erros)

    def test_fora_de_ordem_e_resultados_intermediarios(self):
        self.assertEqual(self.receber(self.op(3, 30)), 'nova')
        self.assertEqual(self.receber(self.op(2, 20)), 'nova')
        self.assertEqual(self.estado.num_reqs, 0)
        self.assertEqual(self.receber(self.op(1, 10)), 'nova')
        self.aguardar(3)
        respostas = {c.args[0].seq: c.args[0].total_sum
                     for c in self.transporte.enviar_resposta.call_args_list}
        self.assertEqual(respostas, {1: 10, 2: 30, 3: 60})

    def test_duplicata_pendente_e_conflito(self):
        op = self.op(2)
        self.assertEqual(self.receber(op), 'nova')
        self.assertEqual(self.receber(op), 'pendente')
        self.assertEqual(self.receber(replace(op, valor=8)), 'conflito')
        self.assertEqual(len(self.rm._threads), 1)

    def test_duplicata_aplicada_responde_com_soma_original(self):
        op = self.op(1, 10)
        self.receber(op)
        self.aguardar(1)
        self.receber(self.op(2, 20))
        self.aguardar(2)
        self.assertEqual(self.receber(op), 'duplicada')
        self.assertEqual(self.transporte.enviar_resposta.call_args.args[0].total_sum, 10)
        self.assertEqual(self.estado.total_sum, 30)
        self.assertEqual(self.receber(replace(op, valor=99)), 'antiga')

    def test_duplicata_antiga_da_mesma_sessao(self):
        op = self.op(1)
        self.receber(op)
        self.aguardar(1)
        self.receber(self.op(2, sessao=op.sessao, id_req=2))
        self.aguardar(2)
        self.assertEqual(self.receber(op), 'antiga')
        self.assertEqual(self.estado.total_sum, 14)

    def test_valida_origem_visao_sessao_e_valor(self):
        op = self.op(1)
        for origem in [('127.0.0.8', 4001), (ORIGEM[0], 9999)]:
            self.assertEqual(self.rm.receber_operacao(op, origem), 'invalida')
        for campos in [dict(epoca=0), dict(visao=2), dict(valor=0), dict(sessao=None)]:
            self.assertEqual(self.receber(replace(op, **campos)), 'invalida')
        self.assertEqual(self.estado.num_reqs, 0)

    def test_buffer_cheio_admite_proxima_sequencia(self):
        self.receber(self.op(2))
        self.receber(self.op(3))
        self.assertEqual(self.receber(self.op(4)), 'cheio')
        self.assertEqual(self.receber(self.op(1)), 'nova')
        self.aguardar(3)
        self.assertEqual(self.receber(self.op(4)), 'nova')
        self.aguardar(4)

    def test_nack_tem_prazo_absoluto_e_repeticao(self):
        self.receber(self.op(2))
        self.agora = .019
        self.assertFalse(self.rm.verificar_lacuna())
        self.receber(self.op(2))
        self.agora = .02
        self.assertTrue(self.rm.verificar_lacuna())
        self.transporte.enviar_nack.assert_called_once_with(RM, 0, 1, 1, ORIGEM)
        self.assertFalse(self.rm.verificar_lacuna())
        self.agora = .04
        self.assertTrue(self.rm.verificar_lacuna())
        self.receber(self.op(1))
        self.aguardar(2)
        self.agora = 1
        self.assertFalse(self.rm.verificar_lacuna())

    def test_snapshot_desbloqueia_pendencias(self):
        self.receber(self.op(2, 20))
        op = self.op(1, 10)
        estado = EstadoRecuperado(1, 10, {op.chave: ResultadoCliente(1, 10, 1, 10)})
        self.assertTrue(self.rm.instalar_estado((1, 1), estado))
        self.aguardar(2)
        self.assertEqual(self.estado.total_sum, 30)
        self.assertEqual(self.receber(op), 'duplicada')

    def test_snapshot_nao_regride_e_rejeita_invalido(self):
        self.receber(self.op(1))
        self.aguardar(1)
        self.rm.instalar_estado((1, 1), EstadoRecuperado(0, 0, {}))
        self.assertEqual(self.estado.num_reqs, 1)
        with self.assertRaises(ValueError):
            self.rm.instalar_estado((1, 1), EstadoRecuperado(0, 10, {}))

    def test_snapshot_cobre_operacoes_que_estavam_aguardando(self):
        self.receber(self.op(2, 20))
        self.receber(self.op(3, 30))
        tabela = {self.op(n).chave: ResultadoCliente(1, n * 10, n, soma)
                  for n, soma in [(1, 10), (2, 30), (3, 60)]}
        self.rm.instalar_estado((1, 1), EstadoRecuperado(3, 60, tabela))
        self.aguardar(3)
        self.assertEqual(self.estado.total_sum, 60)

    def test_soma_mantem_convencao_de_64_bits(self):
        self.receber(self.op(1, (1 << 64) - 1))
        self.aguardar(1)
        self.receber(self.op(2, 1))
        self.aguardar(2)
        self.assertEqual(self.estado.total_sum, 0)

    def test_revisao_preserva_buffer_e_atualiza_respostas(self):
        self.receber(self.op(2))
        nova = replace(self.visao, visao=2)
        self.rm.atualizar_topologia(nova, ORIGEM)
        self.receber(self.op(1, visao=2))
        self.aguardar(2)
        self.assertTrue(all(c.args[0].visao == 2
                            for c in self.transporte.enviar_resposta.call_args_list))

    def test_suspender_encerra_threads_e_nova_epoca_limpa_buffer(self):
        self.receber(self.op(2))
        self.rm.atualizar_topologia(replace(self.visao, epoca=2), ORIGEM)
        self.assertFalse(self.rm.ativo)
        self.assertFalse(self.rm._threads)
        self.assertFalse(self.rm.pendentes)
        self.assertEqual(self.receber(self.op(1)), 'inativo')
        self.assertEqual(self.estado.num_reqs, 0)

    def test_topologia_antiga_nao_suspende_nem_descarta_pendencias(self):
        atual = replace(self.visao, epoca=2, visao=3)
        self.estado.instalar_visao(atual, ORIGEM)
        self.receber(self.op(2, epoca=2, visao=3))
        for antiga in (replace(atual, visao=2, servidores={FE: True, RM: False}),
                       replace(atual, epoca=1, visao=99, servidores={FE: True})):
            self.assertFalse(self.rm.atualizar_topologia(antiga, ORIGEM))
            self.assertTrue(self.rm.ativo)
            self.assertIn(2, self.rm.pendentes)
            self.assertEqual(self.estado.visao, atual)
        self.receber(self.op(1, epoca=2, visao=3))
        self.aguardar(2)
        self.assertEqual(self.estado.total_sum, 14)

    def test_topologia_conflitante_nao_suspende_rm(self):
        self.receber(self.op(2))
        conflito = replace(self.visao, servidores={FE: True, RM: False})
        with self.assertRaises(ValueError):
            self.rm.atualizar_topologia(conflito, ORIGEM)
        self.assertTrue(self.rm.ativo)
        self.assertIn(2, self.rm.pendentes)
        self.assertEqual(self.estado.visao, self.visao)

    def test_remocao_valida_suspende_rm_e_limpa_pendencias(self):
        self.receber(self.op(2))
        nova = replace(self.visao, visao=2, servidores={FE: True, RM: False})
        self.assertTrue(self.rm.atualizar_topologia(nova, ORIGEM))
        self.assertFalse(self.rm.ativo)
        self.assertFalse(self.rm._threads)
        self.assertFalse(self.rm.pendentes)
        self.assertEqual(self.estado.visao, nova)

    def test_erro_envio_nao_desfaz_soma(self):
        self.transporte.enviar_resposta.side_effect = OSError('perda local')
        self.receber(self.op(1))
        self.aguardar(1)
        self.assertTrue(self.rm.ativo)
        self.assertEqual(self.estado.total_sum, 7)


class TestReplicacaoReal(unittest.TestCase):
    def test_fe_e_dois_rms_concorrentes_com_perda_e_duplicacao(self):
        origem = ORIGEM
        replicas = []
        transporte = Mock()
        fe = Frontend(transporte, Mock(), ConfigFrontend(
            retransmissao=.01, timeout_resposta=2))
        self.addCleanup(fe.suspender)
        ids = {RM, RM + 1}
        visao = VisaoCluster(1, 1, FE, ids)
        for identidade in ids:
            estado = EstadoServidor()
            estado.instalar_visao(visao, origem)
            tr = Mock()
            tr.enviar_resposta.side_effect = lambda r, _: fe.receber_resposta(r)
            rm = ReplicaManager(identidade, estado, tr, Mock())
            rm.ativar()
            self.addCleanup(rm.suspender)
            replicas.append(rm)
        enviados = set()
        def enviar(op):
            if op.seq == 1 and 1 not in enviados:
                enviados.add(1)
                return
            for rm in replicas:
                rm.receber_operacao(op, origem)
                rm.receber_operacao(op, origem)
        transporte.enviar_operacao.side_effect = enviar
        fe.ativar(visao)
        concluiu = threading.Event()
        resultados = []
        def ack(*args):
            resultados.append(args[-1])
            if len(resultados) == 20:
                concluiu.set()
        transporte.enviar_ack.side_effect = ack
        for n in range(1, 21):
            self.assertEqual(fe.receber_requisicao(('127.0.0.10', 5000 + n),
                                                  UUID(int=n), 1, n), 'nova')
        self.assertTrue(concluiu.wait(5))
        for rm in replicas:
            self.assertEqual((rm.estado.num_reqs, rm.estado.total_sum), (20, 210))
            self.assertFalse(rm.erros)
        self.assertEqual(fe.estado().total_sum, 210)
        self.assertEqual(sorted(r.num_reqs for r in resultados), list(range(1, 21)))
        self.assertFalse(fe.erros)

    def test_nack_de_rm_a_frente_envia_prefixo_confirmado(self):
        transporte = Mock()
        fe = Frontend(transporte, Mock())
        self.addCleanup(fe.suspender)
        fe.ativar(VisaoCluster(1, 1, FE, {RM}))
        self.assertTrue(fe.receber_nack(RM, 5, 1, 1))
        self.assertEqual(transporte.enviar_estado.call_args.args[-1].seq, 0)

    def test_igualdade_compara_deduplicacao_e_ignora_sessoes_vazias(self):
        chave = ('127.0.0.1', 5000, UUID(int=1))
        a = EstadoRecuperado(0, 0, {})
        b = EstadoRecuperado(0, 0, {chave: ResultadoCliente()})
        self.assertTrue(estados_iguais(a, b))
        self.assertFalse(estados_iguais(a, EstadoRecuperado(1, 7, {})))
        a = EstadoRecuperado(1, 7, {chave: ResultadoCliente(1, 7, 1, 7)})
        self.assertFalse(estados_iguais(a, EstadoRecuperado(1, 7, {})))

    def test_parametros_rm_e_prazos(self):
        cfg = parametros_cluster({'SD_RM_MAX_PENDENTES': '32'})
        self.assertEqual((cfg.rm_max_pendentes, cfg.nack_espera_s,
                          cfg.fe_resposta_s, cfg.fe_max_pendentes), (32, .02, .1, 64))
        with self.assertRaises(ValueError):
            parametros_cluster({'SD_RM_MAX_PENDENTES': '0'})

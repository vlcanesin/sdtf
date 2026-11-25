"""Continuidade e deduplicação quando o FE é o único servidor ativo."""
from concurrent.futures import ThreadPoolExecutor
import unittest
import threading
from unittest.mock import Mock
from uuid import UUID

from src.cluster.frontend import (Frontend, ConfigFrontend, VisaoCluster,
                                  EstadoRecuperado, ResultadoCliente, MASK64)
from simulador_cluster import ReplicaSimulada
from test_frontend import Transporte


class TestFrontendUnico(unittest.TestCase):
    def setUp(self):
        self.t = Transporte()
        self.fe = Frontend(self.t, Mock(), ConfigFrontend(retransmissao=0.01))
        self.fe.ativar(VisaoCluster(1, 1, 9, set()))
        self.addCleanup(self.encerrar)
        self.addr, self.sessao = ('127.0.0.1', 5000), UUID(int=1)

    def encerrar(self):
        self.fe.suspender()
        self.assertFalse(self.fe.erros)

    def pedido(self, valor=10, id_req=1, sessao=None):
        return self.fe.receber_requisicao(self.addr, sessao or self.sessao, id_req, valor)

    def ack(self):
        return self.t.acks.get(timeout=2)[2]

    def test_soma_local_e_duplicata_repetem_o_mesmo_resultado(self):
        self.assertEqual(self.pedido(), 'nova')
        resultado = self.ack()
        self.assertEqual(resultado, ResultadoCliente(1, 10, 1, 10))
        self.assertTrue(self.t.operacoes.empty())
        self.assertEqual(self.pedido(), 'concluida')
        self.assertEqual(self.ack(), resultado)
        self.assertEqual(self.fe.estado().seq, 1)

    def test_ack_perdido_nao_repete_soma(self):
        enviar = self.t.enviar_ack
        tentou = threading.Event()
        def perder(*args):
            tentou.set()
            raise OSError('ACK perdido')
        self.t.enviar_ack = perder
        self.pedido()
        self.assertTrue(tentou.wait(2))
        # Suspender aguarda a conclusão, inclusive o envio que falhou.
        self.fe.suspender()
        self.assertEqual(self.fe.estado().total_sum, 10)
        self.t.enviar_ack = enviar
        self.fe.ativar(VisaoCluster(2, 1, 9, set()))
        self.assertEqual(self.pedido(), 'concluida')
        self.assertEqual(self.ack().total_sum, 10)

    def test_concorrencia_confirma_na_ordem_global(self):
        # Retém a emissão até todos os pedidos terem uma sequência atribuída.
        with self.fe._emissao:
            for i in range(1, 17):
                self.assertEqual(self.pedido(i, sessao=UUID(int=i)), 'nova')
                self.assertEqual(self.pedido(i, sessao=UUID(int=i)), 'pendente')
        resultados = [self.ack() for _ in range(16)]
        self.assertEqual([r.num_reqs for r in resultados], list(range(1, 17)))
        self.assertEqual([r.total_sum for r in resultados],
                         [n * (n + 1) // 2 for n in range(1, 17)])
        self.assertTrue(self.t.operacoes.empty())

    def test_limite_e_validacoes_permanecem_no_modo_local(self):
        self.fe.config = ConfigFrontend(max_pendentes=1)
        with self.fe._emissao:
            self.assertEqual(self.pedido(), 'nova')
            self.assertEqual(self.pedido(sessao=UUID(int=2)), 'ocupado')
            self.assertEqual(self.fe._seq, 1)
            self.assertEqual(self.pedido(11), 'conflito')
            self.assertEqual(self.pedido(0), 'invalida')
        self.ack()
        self.assertEqual(self.pedido(id_req=3), 'fora_de_ordem')
        self.assertEqual(self.ack().id_req, 1)
        self.fe.suspender()
        self.assertEqual(self.pedido(id_req=2), 'inativo')

    def test_overflow_preserva_soma_em_64_bits(self):
        self.pedido(MASK64)
        self.assertEqual(self.ack().total_sum, MASK64)
        self.pedido(1, 2)
        self.assertEqual(self.ack().total_sum, 0)

    def test_promocao_preserva_resultado_aplicado_antes_da_queda(self):
        self.fe.suspender()
        r = ResultadoCliente(1, 7, 1, 7)
        estado = EstadoRecuperado(1, 7, {(*self.addr, self.sessao): r})
        self.fe.ativar(VisaoCluster(2, 1, 9, set()), estado)
        self.assertEqual(self.pedido(7), 'concluida')
        self.assertEqual(self.ack(), r)
        self.pedido(5, 2)
        self.assertEqual(self.ack(), ResultadoCliente(2, 5, 2, 12))

    def test_ingresso_recupera_somas_locais_e_retorna_a_exigir_votos(self):
        self.pedido()
        self.ack()
        self.assertTrue(self.fe.preparar_replica(1))
        _, visao, estado = self.t.recuperacoes.get(timeout=1)
        rm = ReplicaSimulada(1)
        rm.recuperar(estado)
        self.assertEqual((estado.seq, estado.total_sum), (1, 10))
        self.pedido(5, 2)
        op = self.t.operacoes.get(timeout=1)
        self.assertEqual((op.seq, op.visao), (2, visao.visao))
        # Enquanto o RM participa, somente o voto permite confirmar.
        with self.fe._emissao:
            self.assertTrue(self.t.acks.empty())
            for voto in rm.receber(op):
                self.fe.receber_resposta(voto)
        self.assertEqual(self.ack().total_sum, 15)
        self.assertEqual(rm.soma, 15)

    def test_ingresso_com_pedido_local_pendente_nao_perde_sequencia(self):
        with self.fe._emissao:
            self.pedido()
            self.fe.preparar_replica(1)
        _, _, estado = self.t.recuperacoes.get(timeout=1)
        self.assertEqual(estado.seq, 0)
        rm = ReplicaSimulada(1)
        rm.recuperar(estado)
        op = self.t.operacoes.get(timeout=1)
        for voto in rm.receber(op):
            self.fe.receber_resposta(voto)
        self.assertEqual(self.ack().total_sum, 10)

    def test_saida_do_ultimo_rm_conclui_pendencias_e_ignora_voto_antigo(self):
        self.fe.preparar_replica(1)
        self.pedido()
        op = self.t.operacoes.get(timeout=1)
        rm = ReplicaSimulada(1)
        voto = rm.receber(op)[0]  # O RM aplicou, mas seu voto não chegou ao FE.
        self.assertTrue(self.fe.informar_membro('falha', 1))
        self.assertEqual(self.ack().total_sum, 10)
        self.assertFalse(self.fe.receber_resposta(voto))
        self.assertEqual(self.pedido(), 'concluida')
        self.assertEqual(self.ack().num_reqs, 1)
        self.fe.preparar_replica(1)
        self.t.recuperacoes.get(timeout=1)  # Snapshot do primeiro ingresso.
        _, _, estado = self.t.recuperacoes.get(timeout=1)
        rm.recuperar(estado)
        self.pedido(5, 2)
        op = self.t.operacoes.get(timeout=1)
        for resposta in rm.receber(op):
            self.fe.receber_resposta(resposta)
        self.assertEqual(self.ack().total_sum, 15)

    def test_falha_publicacao_impede_processamento_local_prematuro(self):
        self.fe.preparar_replica(1)
        self.pedido()
        self.t.operacoes.get(timeout=1)
        publicar = self.t.propagar_topologia
        with self.fe._emissao:
            self.t.propagar_topologia = Mock(side_effect=OSError('rede'))
            self.fe.informar_membro('falha', 1)
            self.assertTrue(self.fe._topologia_pendente)
            self.assertIsNone(self.fe._resultado(self.fe._pendentes[1]))
            self.assertEqual(self.fe.estado().seq, 0)
            self.t.propagar_topologia = publicar
        self.fe.verificar_timeouts()
        self.assertEqual(self.ack().total_sum, 10)

    def test_envio_do_ack_nao_mantem_lock_do_estado(self):
        enviar = self.t.enviar_ack
        with ThreadPoolExecutor(max_workers=1) as pool:
            def observar(addr, sessao, resultado):
                e = pool.submit(self.fe.estado).result(timeout=1)
                self.assertEqual(e.seq, resultado.num_reqs)
                enviar(addr, sessao, resultado)
            self.t.enviar_ack = observar
            self.pedido()
            self.assertEqual(self.ack().total_sum, 10)

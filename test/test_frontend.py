"""Contrato do frontend; transporte controlado, sem módulos dos colegas."""
from pathlib import Path
import queue
import sys
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from unittest.mock import Mock
from uuid import UUID

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.cluster.frontend import (Frontend, ConfigFrontend, VisaoCluster, EstadoRecuperado,
                      RespostaReplica, ResultadoCliente, MASK64)


class Transporte:
    def __init__(self):
        self.operacoes = queue.Queue()
        self.acks = queue.Queue()
        self.descobertas = queue.Queue()
        self.recuperacoes = queue.Queue()
        self.topologias = queue.Queue()
        self.tabelas = queue.Queue()

    def enviar_operacao(self, op):
        self.operacoes.put(op)

    def enviar_ack(self, addr, sessao, resultado):
        self.acks.put((addr, sessao, resultado))

    def enviar_descoberta(self, addr, sessao):
        self.descobertas.put((addr, sessao))

    def enviar_estado(self, replica, visao, estado):
        self.recuperacoes.put((replica, visao, estado))

    def propagar_topologia(self, visao):
        self.topologias.put(visao)
        self.tabelas.put(visao.servidores)


class TestFrontend(unittest.TestCase):
    def setUp(self):
        self.t = Transporte()
        self.ui = Mock()
        self.fe = Frontend(self.t, self.ui, ConfigFrontend(retransmissao=0.2, timeout_resposta=1))
        self.addCleanup(self.fe.suspender)
        self.v = VisaoCluster(1, 1, 9, frozenset({1, 2, 3}))
        self.fe.ativar(self.v, EstadoRecuperado(0, 0, {}))
        self.addr = ('127.0.0.1', 5000)
        self.sessao = UUID(int=123)

    def enviar(self, valor=10, id_req=1, sessao=None):
        return self.fe.receber_requisicao(self.addr, sessao or self.sessao, id_req, valor)

    def op(self):
        return self.t.operacoes.get(timeout=2)

    def voto(self, op, replica=1, total=10):
        return RespostaReplica(op.epoca, op.visao, op.seq, replica, op.seq, total)

    def confirmar(self, op, total):
        self.fe.receber_resposta(self.voto(op, 1, total))
        self.fe.receber_resposta(self.voto(op, 2, total))
        self.fe.receber_resposta(self.voto(op, 3, total))
        return self.t.acks.get(timeout=2)[2]

    def test_quorum_e_duplicata_concluida(self):
        self.assertEqual(self.enviar(), 'nova')
        op = self.op()
        r = self.confirmar(op, 10)
        self.assertEqual(r, ResultadoCliente(1, 10, 1, 10))
        self.assertEqual(self.enviar(), 'concluida')
        self.assertEqual(self.t.acks.get(timeout=1)[2], r)
        self.assertEqual(self.fe.estado().seq, 1)

    def test_duplicata_em_voo_e_conflito(self):
        self.enviar()
        self.op()
        self.assertEqual(self.enviar(), 'pendente')
        self.assertEqual(self.enviar(11), 'conflito')
        self.assertEqual(len(self.fe._pendentes), 1)

    def test_voto_duplicado_nao_forma_quorum(self):
        self.enviar()
        op = self.op()
        for _ in range(10):
            self.fe.receber_resposta(self.voto(op))
        self.assertIsNone(self.fe._resultado(self.fe._pendentes[op.seq]))
        self.assertTrue(self.t.acks.empty())
        self.confirmar(op, 10)

    def test_divergencia_exclui_replica(self):
        self.enviar()
        op = self.op()
        self.fe.receber_resposta(self.voto(op, 1, 10))
        self.fe.receber_resposta(self.voto(op, 1, 11))
        self.fe.receber_resposta(self.voto(op, 2, 10))
        self.assertIsNone(self.fe._resultado(self.fe._pendentes[op.seq]))
        self.assertFalse(self.fe.receber_resposta(self.voto(op, 1, 10)))
        self.fe.receber_resposta(self.voto(op, 3, 10))
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 10)

    def test_rejeita_origens_e_identificadores_invalidos(self):
        self.enviar()
        op = self.op()
        r = self.voto(op)
        for invalido in (replace(r, epoca=0), replace(r, visao=2),
                         replace(r, seq=99), replace(r, replica=9),
                         replace(r, num_reqs=2), replace(r, total_sum=-1)):
            self.assertFalse(self.fe.receber_resposta(invalido))
        self.assertTrue(self.t.acks.empty())

    def test_respostas_concordantes_sao_necessarias(self):
        self.enviar()
        op = self.op()
        self.fe.receber_resposta(self.voto(op, 1, 10))
        self.fe.receber_resposta(self.voto(op, 2, 11))
        self.assertIsNone(self.fe._resultado(self.fe._pendentes[op.seq]))
        self.fe.receber_resposta(self.voto(op, 3, 10))
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 10)

    def test_confirma_em_ordem_global(self):
        self.enviar()
        a = self.op()
        self.enviar(20, sessao=UUID(int=2))
        b = self.op()
        for replica in (1, 2, 3):
            self.fe.receber_resposta(self.voto(b, replica, 30))
        self.assertEqual(self.fe.estado().seq, 0)
        self.confirmar(a, 10)
        self.assertEqual(self.t.acks.get(timeout=2)[2].num_reqs, 2)
        self.assertEqual(self.fe.estado().total_sum, 30)

    def test_sessoes_no_mesmo_endereco_sao_independentes(self):
        self.enviar()
        self.confirmar(self.op(), 10)
        self.enviar(999, sessao=UUID(int=2))
        self.confirmar(self.op(), 1009)
        self.enviar()
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 10)

    def test_id_adiantado_nao_recebe_sequencia(self):
        self.assertEqual(self.enviar(id_req=3), 'fora_de_ordem')
        self.assertEqual(self.t.acks.get(timeout=1)[2], ResultadoCliente())
        self.assertTrue(self.t.operacoes.empty())

    def test_descoberta_repetida_preserva_resultado(self):
        self.enviar()
        self.confirmar(self.op(), 10)
        self.assertTrue(self.fe.receber_descoberta(self.addr, self.sessao))
        self.assertTrue(self.fe.receber_descoberta(self.addr, self.sessao))
        self.enviar()
        self.assertEqual(self.t.acks.get(timeout=1)[2].total_sum, 10)

    def test_sem_replicas_atende_com_estado_local(self):
        self.fe.suspender()
        self.fe.ativar(self.v.com_ativos(set(), visao=2), EstadoRecuperado(0, 0, {}))
        self.assertEqual(self.enviar(), 'nova')
        self.assertEqual(self.t.acks.get(timeout=2)[2], ResultadoCliente(1, 10, 1, 10))
        self.assertTrue(self.t.operacoes.empty())
        self.assertTrue(self.fe.receber_descoberta(self.addr, self.sessao))

    def test_limite_nao_cria_buraco(self):
        self.fe.config = ConfigFrontend(max_pendentes=1)
        self.enviar()
        op = self.op()
        self.assertEqual(self.enviar(sessao=UUID(int=2)), 'ocupado')
        self.assertEqual(self.fe._seq, 1)
        self.confirmar(op, 10)

    def test_concorrencia_nao_duplica_sequencia(self):
        with ThreadPoolExecutor(max_workers=10) as pool:
            resultados = list(pool.map(lambda _: self.enviar(), range(30)))
        self.assertEqual(resultados.count('nova'), 1)
        self.assertEqual(self.fe._seq, 1)
        with ThreadPoolExecutor(max_workers=10) as pool:
            list(pool.map(lambda n: self.enviar(sessao=UUID(int=n)), range(200, 220)))
        self.assertEqual(sorted(self.fe._pendentes), list(range(1, 22)))

    def test_remocao_atualiza_quorum_sem_trocar_lider(self):
        self.enviar()
        op = self.op()
        self.fe.informar_membro('falha', 2)
        self.fe.informar_membro('falha', 3)
        self.assertFalse(self.fe.receber_resposta(self.voto(op)))
        self.assertEqual(self.fe._quorum, 1)
        self.assertEqual(self.fe._visao.frontend, self.v.frontend)
        self.assertTrue(self.t.acks.empty())

    def test_retransmite_mesma_operacao_sem_quorum(self):
        self.enviar()
        a = self.op()
        self.assertEqual(self.op(), a)
        self.assertEqual(self.fe.estado().seq, 0)

    def test_suspensao_para_threads_e_rejeita_acks(self):
        self.enviar()
        op = self.op()
        self.fe.suspender()
        self.assertFalse(self.fe._threads)
        self.assertFalse(self.fe.receber_resposta(self.voto(op)))
        self.assertEqual(self.enviar(), 'inativo')
        self.assertTrue(self.t.acks.empty())

    def test_recuperacao_preserva_pedido_aplicado_sem_ack(self):
        self.enviar()
        op = self.op()
        self.fe.suspender()
        recuperado = EstadoRecuperado(1, 10, {op.chave: ResultadoCliente(1, 10, 1, 10)})
        self.fe.ativar(replace(self.v, epoca=2), recuperado)
        self.assertEqual(self.enviar(), 'concluida')
        self.assertEqual(self.t.acks.get(timeout=1)[2].num_reqs, 1)
        self.enviar(20, id_req=2)
        self.assertEqual(self.op().seq, 2)

    def test_snapshot_sem_deduplicacao_e_rejeitado(self):
        self.fe.suspender()
        with self.assertRaises(ValueError):
            self.fe.ativar(replace(self.v, epoca=2), EstadoRecuperado(5, 100, {}))

    def test_nao_ativa_sem_suspender_nem_recua_epoca(self):
        with self.assertRaises(RuntimeError):
            self.fe.ativar(replace(self.v, epoca=2), EstadoRecuperado(0, 0, {}))
        self.fe.suspender()
        with self.assertRaises(ValueError):
            self.fe.ativar(self.v, EstadoRecuperado(0, 0, {}))

    def test_recuperacao_nao_perde_confirmados(self):
        self.enviar()
        self.confirmar(self.op(), 10)
        self.fe.suspender()
        with self.assertRaises(ValueError):
            self.fe.ativar(replace(self.v, epoca=2), EstadoRecuperado(0, 0, {}))

    def test_solicita_recuperacao_sem_historico(self):
        self.assertTrue(self.fe.solicitar_recuperacao(1, 0))
        replica, visao, estado = self.t.recuperacoes.get(timeout=1)
        self.assertEqual((replica, visao, estado.seq), (1, self.v, 0))
        self.assertFalse(self.fe.solicitar_recuperacao(99, 0))

    def test_campos_invalidos(self):
        for valor in (0, -1, MASK64 + 1, True):
            self.assertEqual(self.enviar(valor), 'invalida')
        self.assertEqual(self.fe.receber_requisicao(('x', 5), self.sessao, 1, 10), 'invalida')
        with self.assertRaises(ValueError):
            VisaoCluster(1, 1, 1, {1, 2})

    def test_falha_transporte_retransmite(self):
        original = self.t.enviar_operacao
        self.t.enviar_operacao = Mock(side_effect=[OSError('perda'), None])
        self.enviar()
        limite = time.monotonic() + 2
        while self.t.enviar_operacao.call_count < 2 and time.monotonic() < limite:
            time.sleep(0.005)
        self.assertGreaterEqual(self.t.enviar_operacao.call_count, 2)
        self.assertTrue(self.t.acks.empty())
        self.assertFalse(self.fe.erros)
        self.t.enviar_operacao = original

    def test_erro_programacao_suspende_sem_confirmar(self):
        self.t.enviar_operacao = Mock(side_effect=ValueError('adaptador inválido'))
        self.enviar()
        limite = time.monotonic() + 2
        while not self.fe.erros and time.monotonic() < limite:
            time.sleep(0.005)
        self.fe.suspender()
        self.assertIsInstance(self.fe.erros[0], ValueError)
        self.assertTrue(self.t.acks.empty())
        self.assertFalse(self.fe._threads)

    def test_ack_perdido_permanece_em_cache(self):
        self.t.enviar_ack = Mock(side_effect=OSError('rede indisponível'))
        self.enviar()
        op = self.op()
        for replica in (1, 2):
            self.fe.receber_resposta(self.voto(op, replica))
        limite = time.monotonic() + 2
        while self.fe.estado().seq == 0 and time.monotonic() < limite:
            time.sleep(0.005)
        self.assertEqual(self.fe.estado().seq, 1)
        self.assertEqual(self.enviar(), 'concluida')
        self.t.enviar_ack = Transporte.enviar_ack.__get__(self.t)
        self.assertEqual(self.enviar(), 'concluida')
        self.assertEqual(self.t.acks.get(timeout=1)[2].total_sum, 10)

    def test_prazo_frontend_nao_e_renovado_por_votos(self):
        agora = [0.0]
        self.fe.relogio = lambda: agora[0]
        self.enviar()
        op = self.op()
        # A primeira emissão termina ao liberar a barreira. Acordar o worker
        # com votos repetidos não deve deslocar o prazo de 0.2 s.
        with self.fe._emissao:
            pass
        for instante in (0.05, 0.10, 0.15, 0.21):
            agora[0] = instante
            self.fe.receber_resposta(self.voto(op))
        self.assertEqual(self.op(), op)
        self.assertTrue(self.t.acks.empty())

    def test_suspender_aguarda_emissao_e_bloqueia_novas(self):
        entrou, liberar, suspenso = threading.Event(), threading.Event(), threading.Event()
        def bloquear(op):
            entrou.set()
            if not liberar.wait(2):
                raise RuntimeError('Teste não liberou transporte')
        self.t.enviar_operacao = Mock(side_effect=bloquear)
        self.enviar()
        self.assertTrue(entrou.wait(1))
        thread = threading.Thread(target=lambda: (self.fe.suspender(), suspenso.set()))
        thread.start()
        self.assertFalse(suspenso.wait(0.02))
        liberar.set()
        thread.join(2)
        self.assertTrue(suspenso.is_set())
        self.assertEqual(self.enviar(sessao=UUID(int=99)), 'inativo')
        self.assertEqual(self.t.enviar_operacao.call_count, 1)


if __name__ == '__main__':
    unittest.main()

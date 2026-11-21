"""Integração da lógica com réplicas simuladas, sem afirmar consenso real."""
from pathlib import Path
import sys
import queue
import threading
import unittest
from unittest.mock import Mock
from uuid import UUID

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.cluster.frontend import Frontend, ConfigFrontend, VisaoCluster, EstadoRecuperado
from simulador_cluster import ReplicaSimulada
from test_frontend import Transporte


class TestClusterSimulado(unittest.TestCase):
    def setUp(self):
        self.t = Transporte()
        self.rs = [ReplicaSimulada(i) for i in (1, 2, 3)]
        self.fe = Frontend(self.t, Mock(), ConfigFrontend(retransmissao=0.02))
        self.addCleanup(self.fe.suspender)
        self.fe.ativar(VisaoCluster(1, 1, 9, {1, 2, 3}), EstadoRecuperado(0, 0, {}))
        self.t.enviar_operacao = self.entregar

    def entregar(self, op):
        for r in self.rs:
            if r.id not in self.fe._visao.replicas:
                continue  # O promovido a FE deixa de executar como réplica.
            for resposta in r.receber(op):
                self.fe.receber_resposta(resposta)

    def enviar(self, sessao, valor=10, id_req=1):
        return self.fe.receber_requisicao(('127.0.0.1', 5000), UUID(int=sessao), id_req, valor)

    def test_multiplos_clientes_prefixos_e_overflow(self):
        valores = [2**64 - 1, 1] + list(range(1, 31))
        total = 0
        for n, valor in enumerate(valores, 1):
            self.assertEqual(self.enviar(n, valor), 'nova')
            resultado = self.t.acks.get(timeout=2)[2]
            total = (total + valor) & (2**64 - 1)
            self.assertEqual((resultado.num_reqs, resultado.total_sum), (n, total))
        self.assertEqual(self.rs[0].prefixos, self.rs[1].prefixos)
        self.assertEqual(self.rs[0].prefixos, self.rs[2].prefixos)

    def test_perda_operacao_e_resposta(self):
        tentativas = [0]
        def entregar(op):
            tentativas[0] += 1
            for r in self.rs:
                if tentativas[0] == 1 and r.id != 1:
                    continue
                for resposta in r.receber(op):
                    if tentativas[0] == 1:
                        continue
                    self.fe.receber_resposta(resposta)
        self.t.enviar_operacao = entregar
        self.enviar(1)
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 10)
        self.assertGreaterEqual(tentativas[0], 2)
        self.assertEqual([r.seq for r in self.rs], [1, 1, 1])

    def test_reordenacao_preserva_totais_intermediarios(self):
        primeira = []
        def entregar(op):
            if op.seq == 1 and not primeira:
                primeira.append(op)
                return
            self.entregar(op)
            if op.seq == 2 and primeira:
                self.entregar(primeira[0])
        self.t.enviar_operacao = entregar
        self.enviar(1)
        self.enviar(2, 20)
        respostas = [self.t.acks.get(timeout=2)[2] for _ in range(2)]
        self.assertEqual([(r.num_reqs, r.total_sum) for r in respostas], [(1, 10), (2, 30)])

    def test_queda_replica_retorno_e_update(self):
        self.rs[2].ativa = False
        self.enviar(1)
        self.t.acks.get(timeout=2)
        self.assertEqual(self.rs[2].seq, 0)
        self.fe.preparar_replica(3)
        _, visao, estado = self.t.recuperacoes.get(timeout=1)
        self.rs[2].recuperar(estado)
        self.rs[2].ativa = True
        self.fe.confirmar_sincronizacao(3, visao.epoca, visao.visao, estado.seq)
        self.enviar(2)
        self.t.acks.get(timeout=2)
        self.assertEqual([r.soma for r in self.rs], [20, 20, 20])

    def test_promocao_apos_aplicacao_parcial_sem_quorum(self):
        aplicado = threading.Event()
        def parcial(op):
            self.rs[0].receber(op)
            aplicado.set()
        self.t.enviar_operacao = parcial
        self.enviar(1)
        self.assertTrue(aplicado.wait(2))
        self.fe.suspender()
        self.assertTrue(self.t.acks.empty())
        recuperado = self.rs[0].snapshot()
        # A reconciliação é explícita e pertence à replicação/eleição reais.
        for r in self.rs[1:]:
            r.recuperar(recuperado)
        self.fe.ativar(VisaoCluster(2, 1, 1, {2, 3}), recuperado)
        self.t.enviar_operacao = self.entregar
        self.assertEqual(self.enviar(1), 'concluida')
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 10)
        self.enviar(1, 20, 2)
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 30)

    def test_falhas_sucessivas_exigem_nova_visao(self):
        self.enviar(1)
        self.t.acks.get(timeout=2)
        self.fe.suspender()
        estado = self.rs[0].snapshot()
        self.fe.ativar(VisaoCluster(2, 1, 1, {2, 3}), estado)
        self.rs[1].ativa = False
        self.enviar(2)
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 20)
        self.assertEqual(self.fe._visao.replicas, {3})
        self.assertEqual(self.fe._visao.frontend, 1)
        self.fe.suspender()
        self.fe.ativar(VisaoCluster(3, 1, 2, {3}), self.rs[2].snapshot())
        self.assertEqual(self.enviar(2), 'concluida')
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 20)


if __name__ == '__main__':
    unittest.main()

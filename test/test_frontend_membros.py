"""Estado delegado, mudanças de membros e recuperação sem histórico."""
from dataclasses import replace
from pathlib import Path
import queue
import sys
import unittest
from unittest.mock import Mock
from uuid import UUID

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from estado import EstadoServidor
from frontend import Frontend, ConfigFrontend, VisaoCluster, RespostaReplica
from test_frontend import Transporte
from simulador_cluster import ReplicaSimulada


class TestMembros(unittest.TestCase):
    def setUp(self):
        self.t = Transporte()
        self.dados = EstadoServidor()
        self.agora = [0.0]
        self.fe = Frontend(self.t, Mock(), ConfigFrontend(retransmissao=0.02, timeout_rm=5),
                           lambda: self.agora[0], estado=self.dados)
        self.addCleanup(self.fe.suspender)
        self.v = VisaoCluster(1, 1, 9, {1, 2, 3})
        self.fe.ativar(self.v)
        self.addr, self.sessao = ('127.0.0.1', 5500), UUID(int=1)

    def enviar(self, id_req=1, valor=10):
        return self.fe.receber_requisicao(self.addr, self.sessao, id_req, valor)

    def op(self):
        return self.t.operacoes.get(timeout=2)

    def responder(self, op, replica, total=10):
        return self.fe.receber_resposta(RespostaReplica(op.epoca, op.visao, op.seq,
                                                       replica, op.seq, total))

    def nova_revisao(self):
        self.agora[0] += 0.1
        with self.fe._cond:
            self.fe._cond.notify_all()
        while True:
            op = self.op()
            if op.visao == self.fe._visao.visao:
                return op

    def confirmar(self):
        self.enviar()
        op = self.op()
        self.responder(op, 1)
        self.responder(op, 2)
        return op, self.t.acks.get(timeout=2)[2]

    def test_estado_compartilhado_sobrevive_ao_frontend(self):
        op, resultado = self.confirmar()
        self.fe.suspender()
        self.assertEqual(self.dados.resultado(op.chave), resultado)
        novo = Frontend(self.t, Mock(), estado=self.dados)
        self.addCleanup(novo.suspender)
        novo.ativar(replace(self.v, epoca=2, frontend=1, replicas={2, 3}))
        self.assertEqual(novo.receber_requisicao(self.addr, self.sessao, 1, 10), 'concluida')
        self.assertEqual(self.t.acks.get(timeout=1)[2], resultado)
        self.assertEqual(self.dados.membros(), {1, 2, 3})

    def test_snapshot_nao_muda_com_confirmacoes_novas(self):
        antigo = self.dados.snapshot()
        self.confirmar()
        self.assertEqual(antigo.seq, 0)
        self.assertFalse(antigo.clientes)
        with self.assertRaises(TypeError):
            antigo.clientes['x'] = None
        with self.assertRaises(ValueError):
            self.dados.instalar(antigo)
        self.assertEqual(self.dados.snapshot().seq, 1)

    def test_timeout_recalcula_e_reenvia_mesma_sequencia(self):
        self.enviar()
        original = self.op()
        self.responder(original, 1)
        self.agora[0] = 6
        self.fe.verificar_timeouts()
        self.assertEqual(self.dados.membros(), {9, 1})
        topologia = self.t.topologias.get(timeout=1)
        self.assertEqual((topologia.epoca, topologia.frontend), (1, 9))
        self.assertEqual(self.fe._quorum, 1)
        self.assertFalse(self.responder(original, 1))
        op = self.nova_revisao()
        self.assertEqual((op.seq, op.id_req, op.valor), (1, 1, 10))
        self.responder(op, 1)
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 10)
        self.assertEqual(self.dados.num_reqs, 1)

    def test_detecta_ausente_mesmo_apos_quorum(self):
        op, _ = self.confirmar()
        self.agora[0] = 6
        self.assertEqual(self.fe.verificar_timeouts(), {3})
        self.assertEqual(self.fe._visao.replicas, {1, 2})
        self.assertEqual(self.dados.num_reqs, op.seq)

    def test_resposta_tardia_confirmada_prova_atividade(self):
        op, _ = self.confirmar()
        self.responder(op, 3)
        self.agora[0] = 6
        self.assertFalse(self.fe.verificar_timeouts())
        self.assertEqual(self.fe._visao.replicas, {1, 2, 3})

    def test_timeout_absoluto_nao_renova_ao_retransmitir(self):
        self.enviar()
        self.op()
        for instante in (1, 2, 3, 4):
            self.agora[0] = instante
            with self.fe._cond:
                self.fe._cond.notify_all()
            self.op()
        self.agora[0] = 6
        self.fe.verificar_timeouts()
        self.assertFalse(self.fe._visao.replicas)
        self.assertTrue(self.fe._ativo)
        self.assertTrue(self.t.acks.empty())
        self.assertTrue(self.fe.receber_descoberta(self.addr, self.sessao))

    def test_nack_envia_tabela_completa_com_deduplicacao(self):
        op, resultado = self.confirmar()
        self.enviar(2, 20)
        pendente = self.op()
        self.assertTrue(self.fe.receber_nack(3, 0, 1, 1))
        replica, visao, estado = self.t.recuperacoes.get(timeout=1)
        self.assertEqual((replica, visao), (3, self.v))
        self.assertEqual((estado.seq, estado.total_sum), (1, 10))
        self.assertEqual(estado.clientes[op.chave], resultado)
        self.assertIn(pendente.seq, self.fe._pendentes)
        self.assertFalse(self.fe.receber_nack(3, 0, 0, 1))
        self.assertFalse(self.fe.receber_nack(99, 0, 1, 1))

    def test_nack_nao_renova_prazo_dos_outros_rms(self):
        self.enviar()
        self.op()
        self.agora[0] = 4
        self.fe.receber_nack(1, 0, 1, 1)
        self.agora[0] = 6
        self.fe.verificar_timeouts()
        self.assertEqual(self.fe._visao.replicas, {1})

    def test_ingresso_aguarda_snapshot_atual(self):
        self.assertTrue(self.fe.preparar_replica(4))
        _, v, e = self.t.recuperacoes.get(timeout=1)
        self.assertNotIn(4, self.dados.membros())
        self.confirmar()
        self.assertFalse(self.fe.confirmar_sincronizacao(4, v.epoca, v.visao, e.seq))
        _, v, e = self.t.recuperacoes.get(timeout=1)
        self.assertEqual(e.seq, 1)
        self.assertTrue(self.fe.confirmar_sincronizacao(4, v.epoca, v.visao, e.seq))
        self.assertIn(4, self.dados.membros())
        self.assertFalse(self.fe.confirmar_sincronizacao(4, v.epoca, v.visao, e.seq))
        self.assertEqual(self.fe._quorum, 3)

    def test_falha_propagacao_impede_confirmar_antes_da_publicacao(self):
        self.enviar()
        self.op()
        publicar = self.t.propagar_topologia
        with self.fe._emissao:
            self.t.propagar_topologia = Mock(side_effect=OSError('indisponível'))
            self.fe.informar_membro('falha', 3)
            self.assertTrue(self.fe._topologia_pendente)
            self.assertEqual(self.enviar(), 'ocupado')
            self.assertTrue(self.t.acks.empty())
            self.t.propagar_topologia = publicar
        self.fe.verificar_timeouts()
        self.assertFalse(self.fe._topologia_pendente)
        self.assertEqual(self.t.topologias.get(timeout=1).replicas, {1, 2})

    def test_rm_caido_pedido_pendente_e_retorno_sem_somar_duas_vezes(self):
        self.fe.suspender()
        self.fe.ativar(replace(self.v, visao=2, replicas={1, 2}))
        replicas = {1: ReplicaSimulada(1), 2: ReplicaSimulada(2)}
        replicas[2].ativa = False
        self.enviar()
        op = self.op()
        for r in replicas[1].receber(op):
            self.fe.receber_resposta(r)
        self.assertTrue(self.t.acks.empty())
        self.agora[0] = 6
        self.fe.verificar_timeouts()
        repetida = self.nova_revisao()
        for r in replicas[1].receber(repetida):
            self.fe.receber_resposta(r)
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 10)
        self.assertEqual(replicas[1].seq, 1)
        self.fe.preparar_replica(2)
        _, v, e = self.t.recuperacoes.get(timeout=1)
        replicas[2].recuperar(e)
        replicas[2].ativa = True
        self.assertTrue(self.fe.confirmar_sincronizacao(2, v.epoca, v.visao, e.seq))
        self.enviar(2, 20)
        op = self.op()
        for rm in replicas.values():
            for resposta in rm.receber(op):
                self.fe.receber_resposta(resposta)
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 30)
        self.assertEqual([(r.seq, r.soma) for r in replicas.values()], [(2, 30), (2, 30)])
        self.assertEqual(self.dados.num_reqs, 2)

    def test_falha_de_envio_de_estado_nao_admite_replica(self):
        self.t.enviar_estado = Mock(side_effect=OSError('rede'))
        self.assertFalse(self.fe.preparar_replica(4))
        self.assertNotIn(4, self.dados.servidores_ativos)
        self.assertFalse(self.fe.receber_nack(1, 0, 1, 1))


if __name__ == '__main__':
    unittest.main()

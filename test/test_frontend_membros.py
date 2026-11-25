"""Tabela compartilhada e espera por todos os RMs com relógio controlado."""
from dataclasses import replace
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock
from uuid import UUID

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.cluster.estado import EstadoServidor
from src.cluster.frontend import Frontend, ConfigFrontend, VisaoCluster, RespostaReplica
from test_frontend import Transporte
from simulador_cluster import ReplicaSimulada


class TestMembros(unittest.TestCase):
    def setUp(self):
        self.t = Transporte()
        self.dados = EstadoServidor()
        self.agora = [0.0]
        self.fe = Frontend(self.t, Mock(), ConfigFrontend(retransmissao=0.01,
                                                        timeout_resposta=0.05),
                           lambda: self.agora[0], estado=self.dados)
        self.addCleanup(self.fe.suspender)
        self.v = VisaoCluster(1, 1, 9, {1, 2, 3})
        self.fe.ativar(self.v)
        self.addr, self.sessao = ('127.0.0.1', 5500), UUID(int=1)

    def enviar(self, id_req=1, valor=10):
        self.assertEqual(self.fe.receber_requisicao(self.addr, self.sessao, id_req, valor), 'nova')
        return self.t.operacoes.get(timeout=2)

    def responder(self, op, replica, total=10):
        return self.fe.receber_resposta(RespostaReplica(op.epoca, op.visao, op.seq,
                                                       replica, op.seq, total))

    def avancar(self, instante):
        with self.fe._emissao:
            self.agora[0] = instante
            removidos = self.fe.verificar_timeouts()
            with self.fe._cond:
                self.fe._cond.notify_all()
            return removidos

    def confirmar(self):
        op = self.enviar()
        for r in (1, 2, 3):
            self.responder(op, r)
        return op, self.t.acks.get(timeout=2)[2]

    def test_maioria_aguarda_ultimo_rm_antes_do_prazo(self):
        op = self.enviar()
        self.responder(op, 1)
        self.responder(op, 2)
        self.avancar(0.049)
        self.assertTrue(self.t.acks.empty())
        self.assertEqual(self.fe._visao, self.v)
        self.responder(op, 3)
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 10)
        self.assertTrue(self.t.topologias.empty())

    def test_timeout_preserva_votos_e_propaga_antes_do_ack(self):
        op = self.enviar()
        self.responder(op, 1)
        self.responder(op, 2)
        publicar = self.t.propagar_topologia
        def observar(v):
            self.assertTrue(self.t.acks.empty())
            publicar(v)
        self.t.propagar_topologia = observar
        self.assertEqual(self.avancar(0.05), {3})
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 10)
        self.assertEqual(dict(self.dados.servidores), {9: True, 1: True, 2: True, 3: False})
        self.assertEqual(self.t.tabelas.get(timeout=1), self.dados.servidores)
        self.assertEqual(self.fe._quorum, 2)
        self.assertEqual(self.dados.num_reqs, 1)
        self.assertFalse(self.responder(op, 3))

    def test_retransmissoes_e_duplicatas_nao_renovam_prazo(self):
        op = self.enviar()
        for instante in (0.01, 0.02, 0.03, 0.04):
            self.responder(op, 1)
            self.avancar(instante)
            self.assertEqual(self.t.operacoes.get(timeout=2), op)
        self.assertEqual(self.avancar(0.05), {2, 3})
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 10)
        self.assertEqual(self.fe._quorum, 1)

    def test_sem_respostas_remove_rms_e_aplica_no_unico_servidor(self):
        self.enviar()
        self.assertEqual(self.avancar(0.05), {1, 2, 3})
        self.assertTrue(self.fe._ativo)
        self.assertEqual(self.dados.servidores_ativos, {9})
        resultado = self.t.acks.get(timeout=2)[2]
        self.assertEqual((resultado.num_reqs, resultado.total_sum), (1, 10))
        self.assertEqual(self.dados.num_reqs, 1)
        self.assertNotIn(1, self.fe._pendentes)

    def test_todos_respondem_divergentes_sem_maioria_nao_confirma(self):
        op = self.enviar()
        for r in (1, 2, 3):
            self.responder(op, r, r * 10)
        self.assertFalse(self.avancar(0.05))
        self.assertEqual(self.fe._visao, self.v)
        self.assertTrue(self.t.acks.empty())

    def test_resposta_contraditoria_nao_e_ausencia(self):
        op = self.enviar()
        self.responder(op, 1, 10)
        self.responder(op, 1, 11)
        self.responder(op, 2, 20)
        self.responder(op, 3, 30)
        self.assertFalse(self.avancar(0.05))
        self.assertEqual(self.fe._visao, self.v)
        self.assertTrue(self.t.acks.empty())

    def test_nack_envia_prefixo_confirmado_sem_contar_voto(self):
        op, resultado = self.confirmar()
        pendente = self.enviar(2, 20)
        self.assertTrue(self.fe.receber_nack(3, 0, 1, 1))
        replica, visao, estado = self.t.recuperacoes.get(timeout=1)
        self.assertEqual((replica, visao), (3, self.v))
        self.assertEqual((estado.seq, estado.total_sum), (1, 10))
        self.assertEqual(estado.clientes[op.chave], resultado)
        self.assertFalse(self.fe._pendentes[pendente.seq].respostas)
        self.assertFalse(self.fe.receber_nack(3, 0, 0, 1))
        self.assertFalse(self.fe.receber_nack(99, 0, 1, 1))
        self.assertNotIn(99, self.dados.servidores)

    def test_descoberta_envia_estado_antes_de_ativar_e_publicar(self):
        enviar = self.t.enviar_estado
        def observar(replica, v, e):
            self.assertNotIn(4, self.fe._visao.replicas)
            self.assertTrue(v.servidores[4])
            self.assertTrue(self.t.topologias.empty())
            enviar(replica, v, e)
        self.t.enviar_estado = observar
        self.assertTrue(self.fe.preparar_replica(4))
        _, v, e = self.t.recuperacoes.get(timeout=1)
        self.assertTrue(self.dados.servidores[4])
        self.assertEqual(v, self.t.topologias.get(timeout=1))
        self.assertEqual(self.fe._quorum, 3)

    def test_descoberta_repetida_reenvia_estado_e_visao_sem_duplicar(self):
        self.fe.preparar_replica(4)
        _, v, e = self.t.recuperacoes.get(timeout=1)
        self.assertTrue(self.fe.preparar_replica(4))
        self.assertEqual(self.t.recuperacoes.get(timeout=1), (4, v, e))
        self.assertEqual(self.fe._visao, v)
        self.assertEqual(self.t.topologias.qsize(), 2)

    def test_falha_publicacao_bloqueia_ack_ate_reenvio(self):
        op = self.enviar()
        self.responder(op, 1)
        self.responder(op, 2)
        publicar = self.t.propagar_topologia
        with self.fe._emissao:
            self.t.propagar_topologia = Mock(side_effect=OSError('rede'))
            self.avancar(0.05)
            self.assertTrue(self.fe._topologia_pendente)
            self.assertTrue(self.t.acks.empty())
            self.t.propagar_topologia = publicar
        self.fe.verificar_timeouts()
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 10)

    def test_retorno_recupera_sem_somar_duas_vezes(self):
        self.fe.suspender()
        self.fe.ativar(self.v.com_ativos({1, 2}, visao=2))
        r1, r2 = ReplicaSimulada(1), ReplicaSimulada(2)
        op = self.enviar()
        for voto in r1.receber(op):
            self.fe.receber_resposta(voto)
        self.avancar(0.05)
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 10)
        self.assertFalse(self.dados.servidores[2])
        self.fe.preparar_replica(2)
        _, v, e = self.t.recuperacoes.get(timeout=1)
        r2.recuperar(e)
        op = self.enviar(2, 20)
        for rm in (r1, r2):
            for voto in rm.receber(op):
                self.fe.receber_resposta(voto)
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 30)
        self.assertEqual([(r.seq, r.soma) for r in (r1, r2)], [(2, 30), (2, 30)])

    def test_estado_compartilhado_sobrevive_ao_frontend(self):
        op, resultado = self.confirmar()
        self.fe.informar_membro('falha', 3)
        self.fe.suspender()
        novo = Frontend(self.t, Mock(), estado=self.dados)
        self.addCleanup(novo.suspender)
        novo.ativar(VisaoCluster(2, 1, 1, {2}))
        self.assertFalse(self.dados.servidores[3])
        self.assertFalse(self.dados.servidores[9])
        self.assertEqual(novo.receber_requisicao(self.addr, self.sessao, 1, 10), 'concluida')
        self.assertEqual(self.t.acks.get(timeout=1)[2], resultado)
        self.assertEqual(self.dados.resultado(op.chave), resultado)

    def test_snapshot_esta_isolado_e_nao_permite_retrocesso(self):
        antigo = self.dados.snapshot()
        self.confirmar()
        self.assertEqual(antigo.seq, 0)
        with self.assertRaises(TypeError):
            antigo.clientes['x'] = None
        with self.assertRaises(ValueError):
            self.dados.instalar(antigo)

    def test_falha_de_envio_nao_admite_replica(self):
        self.t.enviar_estado = Mock(side_effect=OSError('rede'))
        self.assertFalse(self.fe.preparar_replica(4))
        self.assertNotIn(4, self.dados.servidores)
        self.assertFalse(self.fe.receber_nack(1, 0, 1, 1))

    def test_suspenso_nao_muda_membros(self):
        self.fe.suspender()
        self.assertFalse(self.fe.informar_membro('falha', 3))
        self.assertFalse(self.fe.preparar_replica(4))
        self.assertFalse(self.avancar(10))
        self.assertEqual(self.fe._visao, self.v)

    def test_reativacao_respeita_tabela_atualizada_enquanto_rm(self):
        self.fe.suspender()
        nova = replace(self.v, epoca=3)
        self.dados.instalar_visao(nova)
        with self.assertRaises(ValueError):
            self.fe.ativar(replace(self.v, epoca=2))
        self.assertFalse(self.fe._ativo)
        self.assertEqual(self.dados.visao, nova)

    def test_resposta_depois_do_prazo_nao_evade_remocao(self):
        op = self.enviar()
        self.responder(op, 1)
        self.responder(op, 2)
        with self.fe._emissao:
            self.agora[0] = 0.05
            self.assertFalse(self.responder(op, 3))
            self.assertEqual(self.fe.verificar_timeouts(), {3})
        self.assertEqual(self.t.acks.get(timeout=2)[2].total_sum, 10)

    def test_pedidos_concorrentes_preservam_votos_e_ordem_no_timeout(self):
        a = self.enviar()
        self.responder(a, 1)
        self.responder(a, 2)
        self.avancar(0.02)
        self.assertEqual(self.fe.receber_requisicao(self.addr, UUID(int=2), 1, 20), 'nova')
        while True:
            b = self.t.operacoes.get(timeout=2)
            if b.seq == 2:
                break
        for r in (1, 2, 3):
            self.responder(b, r, 30)
        self.assertTrue(self.t.acks.empty())
        self.avancar(0.05)
        resultados = [self.t.acks.get(timeout=2)[2] for _ in range(2)]
        self.assertEqual([(r.num_reqs, r.total_sum) for r in resultados], [(1, 10), (2, 30)])
        self.assertEqual(self.dados.num_reqs, 2)

    def test_erro_local_de_envio_nao_declara_rms_ausentes(self):
        original = self.t.enviar_operacao
        def falhar(op):
            original(op)
            raise OSError('socket indisponível')
        self.t.enviar_operacao = falhar
        self.enviar()
        # Aguarda a emissão terminar e o tratamento do erro liberar a barreira.
        with self.fe._emissao:
            self.assertFalse(self.avancar(5))
            self.assertEqual(self.fe._visao, self.v)

    def test_publicacao_nao_mantem_lock_do_estado(self):
        from concurrent.futures import ThreadPoolExecutor
        with ThreadPoolExecutor(max_workers=1) as pool:
            def publicar(visao):
                self.assertEqual(pool.submit(lambda: self.dados.servidores).result(timeout=1), visao.servidores)
            self.t.propagar_topologia = publicar
            self.fe.informar_membro('falha', 3)


if __name__ == '__main__':
    unittest.main()

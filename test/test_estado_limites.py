"""Limites do snapshot sem truncar a tabela de deduplicação."""
import unittest
from uuid import UUID

from src.cluster.estado import EstadoRecuperado, ResultadoCliente
from src.cluster.frontend import VisaoCluster
from src.cmn import protocolo as P


class TestEstadoLimites(unittest.TestCase):
    def estado(self, n):
        return EstadoRecuperado(n, n, {
            ('127.0.0.1', 5000, UUID(int=i)): ResultadoCliente(1, 1, i, i)
            for i in range(1, n + 1)
        })

    def test_snapshot_preserva_tabela_nos_limites(self):
        visao = VisaoCluster(1, 1, 9, {1})
        self.assertEqual(P.MAX_CLIENTES_ESTADO, 25)
        for n in (0, 1, P.MAX_CLIENTES_ESTADO):
            with self.subTest(sessoes=n):
                estado = self.estado(n)
                pacote = P.pack_estado(visao, estado)
                self.assertLessEqual(len(pacote), P.MAX_DATAGRAMA_CLUSTER)
                msg = P.unpack(pacote)
                self.assertIsNotNone(msg)
                self.assertEqual(msg[0], P.MSG_ESTADO)
                # O codec transporta época, visão, sequência, soma e tabela.
                self.assertEqual(msg[1:5], (1, 1, n, n))
                self.assertEqual({k: ResultadoCliente(*v) for k, v in msg[5].items()},
                                 dict(estado.clientes))

    def test_snapshot_acima_do_limite_e_rejeitado_sem_truncar(self):
        estado = self.estado(P.MAX_CLIENTES_ESTADO + 1)
        with self.assertRaises(OSError):
            P.pack_estado(VisaoCluster(1, 1, 9, {1}), estado)
        self.assertEqual(len(estado.clientes), P.MAX_CLIENTES_ESTADO + 1)

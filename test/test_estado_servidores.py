"""Registro e propagação da tabela de servidores, sem implementar descoberta."""
from dataclasses import replace
from concurrent.futures import ThreadPoolExecutor
import unittest

from src.cluster.estado import EstadoServidor
from src.cluster.frontend import VisaoCluster


class TestTabelaServidores(unittest.TestCase):
    def setUp(self):
        self.e = EstadoServidor()
        self.v = VisaoCluster(1, 1, 9, {1, 2})
        self.tabela = {9: True, 1: True, 2: True, 3: False}
        self.e.set_servidores(self.v, self.tabela)

    def test_registro_concorrente_e_idempotente_sem_ativacao(self):
        with ThreadPoolExecutor(max_workers=8) as pool:
            resultados = list(pool.map(self.e.registrar_servidor, [4] * 20))
        self.assertEqual(resultados.count(True), 1)
        self.assertFalse(self.e.servidores[4])
        self.assertFalse(self.e.registrar_servidor(1))
        self.assertTrue(self.e.servidores[1])

    def test_copia_nao_permite_alterar_tabela_interna(self):
        self.tabela[1] = False
        self.assertTrue(self.e.servidores[1])
        fotografia = self.e.servidores
        with self.assertRaises(TypeError):
            fotografia[1] = False
        self.e.registrar_servidor(4)
        self.assertNotIn(4, fotografia)

    def test_remocao_mantem_id_e_propaga_para_rm(self):
        nova = replace(self.v, visao=2, replicas={1})
        self.e.atualizar_visao(nova)
        self.assertEqual(self.e.servidores_ativos, {9, 1})
        self.assertFalse(self.e.servidores[2])
        rm = EstadoServidor()
        self.assertTrue(rm.set_servidores(nova, self.e.servidores))
        self.assertEqual(rm.servidores, self.e.servidores)
        self.assertEqual(rm.visao, nova)

    def test_atraso_duplicata_e_conflito_da_propagacao(self):
        nova = replace(self.v, visao=2, replicas={1})
        self.e.atualizar_visao(nova)
        self.assertFalse(self.e.set_servidores(self.v, self.tabela))
        self.assertFalse(self.e.set_servidores(nova, self.e.servidores))
        with self.assertRaises(ValueError):
            self.e.set_servidores(replace(nova, replicas={1, 2}), self.tabela)
        self.assertEqual(self.e.visao, nova)

    def test_nao_perde_ids_conhecidos_nem_aceita_visao_incompativel(self):
        nova = replace(self.v, visao=2)
        for tabela in ({9: True, 1: True, 2: True},
                       {9: True, 1: False, 2: True, 3: False}):
            with self.assertRaises(ValueError):
                self.e.set_servidores(nova, tabela)
        with self.assertRaises(ValueError):
            self.e.atualizar_visao(replace(nova, replicas={1, 2, 99}))
        self.assertEqual(self.e.visao, self.v)

    def test_rejeita_id_e_flag_invalidos(self):
        for id_servidor in (-1, 2**32, True, '127.0.0.1'):
            with self.assertRaises(ValueError):
                self.e.registrar_servidor(id_servidor)
        with self.assertRaises(ValueError):
            self.e.set_servidores(self.v, {9: True, 1: 1, 2: True})


if __name__ == '__main__':
    unittest.main()

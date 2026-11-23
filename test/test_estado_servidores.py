"""A visão é a única fonte dos membros, inclusive dos inativos do anel."""
from dataclasses import replace
import unittest

from src.cluster.estado import EstadoServidor
from src.cluster.frontend import VisaoCluster
from src.cluster.eleicao.anel import membros_da_visao
from src.cmn import protocolo as P
from src.cmn.descoberta import aplicar_topologia


class TestTabelaServidores(unittest.TestCase):
    def setUp(self):
        self.e = EstadoServidor()
        self.tabela = {9: True, 1: True, 2: True, 3: False}
        self.v = VisaoCluster(1, 1, 9, self.tabela)
        self.e.instalar_visao(self.v)

    def test_replicas_e_acessores_derivados_sem_duplicar_estado(self):
        self.assertNotIn('_servidores', vars(self.e))
        self.assertNotIn('replicas', vars(self.v))
        self.assertIs(self.e.servidores, self.e.visao.servidores)
        self.assertEqual(self.v.replicas, {1, 2})
        self.assertEqual(self.e.servidores_ativos, {1, 2, 9})
        self.assertEqual(membros_da_visao(self.e)(), {1, 2, 3, 9})

    def test_copia_imutavel(self):
        self.tabela[1] = False
        self.assertTrue(self.v.servidores[1])
        with self.assertRaises(TypeError):
            self.v.servidores[1] = False

    def test_remocao_preserva_conhecidos(self):
        self.e.instalar_visao(self.v.com_ativos({1}, visao=2))
        self.assertFalse(self.e.servidores[2])
        self.assertEqual(self.e.visao.replicas, {1})
        self.assertEqual(membros_da_visao(self.e)(), {1, 2, 3, 9})

    def test_eleicao_preserva_ids_omitidos_como_inativos(self):
        self.e.instalar_visao(VisaoCluster(2, 1, 2, {1}))
        self.assertEqual(dict(self.e.servidores), {1: True, 2: True, 3: False, 9: False})

    def test_atraso_duplicata_e_conflito(self):
        nova=self.v.com_ativos({1}, visao=2)
        self.e.instalar_visao(nova)
        self.assertFalse(self.e.instalar_visao(self.v))
        self.assertTrue(self.e.instalar_visao(nova))
        with self.assertRaises(ValueError):
            self.e.instalar_visao(nova.com_ativos({1, 2}))
        self.assertEqual(self.e.visao, nova)

    def test_rejeita_id_e_flag_invalidos(self):
        for id_servidor in (-1, 2**32, True, '127.0.0.1'):
            with self.assertRaises(ValueError):
                VisaoCluster(1, 1, 9, {9: True, id_servidor: True})
        for tabela in ({9: True, 1: 1}, {9: False}, {1: True}):
            with self.assertRaises(ValueError):
                VisaoCluster(1, 1, 9, tabela)

    def test_codec_propaga_flags_e_instala_visao_completa(self):
        msg = P.unpack(P.pack_descoberta_fe_ack(self.v))
        self.assertEqual(dict(msg[4]), self.v.servidores)
        rm = EstadoServidor()
        self.assertTrue(aplicar_topologia(rm, msg, ('0.0.0.9', 4000)))
        self.assertEqual(rm.visao, self.v)
        self.assertEqual(rm.num_reqs, 0)
        self.assertFalse(aplicar_topologia(rm, msg, ('0.0.0.8', 4000)))

    def test_codec_rejeita_truncamento_e_ids_duplicados(self):
        pacote=P.pack_descoberta_fe_ack(self.v)
        self.assertIsNone(P.unpack(pacote[:-1]))
        duplicado=P.pack_topologia(1, 1, 9, [(9, True), (9, False)])
        self.assertIsNone(P.unpack(duplicado))


if __name__ == '__main__':
    unittest.main()

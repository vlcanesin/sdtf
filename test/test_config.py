from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.config import ler_configuracao, parametros_cliente
from src.cluster.frontend import ConfigFrontend


class TestConfiguracao(unittest.TestCase):
    def test_comentarios_e_precedencia_do_ambiente(self):
        with tempfile.TemporaryDirectory() as pasta:
            env = Path(pasta) / '.env'
            env.write_text('# cliente\nSD_K_REDISCOVERY=5 # tentativas\n', encoding='utf-8')
            self.assertEqual(ler_configuracao(env, {})['SD_K_REDISCOVERY'], '5')
            self.assertEqual(ler_configuracao(env, {'SD_K_REDISCOVERY': '7'})['SD_K_REDISCOVERY'], '7')

    def test_cliente_e_frontend_leem_parametros(self):
        with patch.dict('os.environ', {'SD_K_REDISCOVERY': '6', 'SD_TIMEOUT_MS': '80',
                                     'SD_FE_MAX_PENDENTES': '12', 'SD_FE_RESPOSTA_S': '0.04',
                                     'SD_RETRANSMISSAO_S': '0.3'}):
            self.assertEqual(parametros_cliente(), (0.08, 6))
            cfg = ConfigFrontend.do_ambiente()
            self.assertEqual((cfg.max_pendentes, cfg.retransmissao), (12, 0.3))
            self.assertEqual(cfg.timeout_resposta, 0.04)

    def test_rejeita_parametros_invalidos(self):
        for valor in ('0', '-1', 'nan', 'inf'):
            with patch.dict('os.environ', {'SD_FE_RESPOSTA_S': valor}):
                with self.assertRaises(ValueError):
                    ConfigFrontend.do_ambiente()
            with patch.dict('os.environ', {'SD_RETRANSMISSAO_S': valor}):
                with self.assertRaises(ValueError):
                    ConfigFrontend.do_ambiente()
            with patch.dict('os.environ', {'SD_TIMEOUT_MS': valor}):
                with self.assertRaises(ValueError):
                    parametros_cliente()

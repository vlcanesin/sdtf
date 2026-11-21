"""Regressões determinísticas de sessões, sem depender da rede."""

from pathlib import Path
import socket
import struct
import sys
import unittest
from uuid import UUID
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import src.cmn.protocolo as P
from src.cmn.descoberta import DescobertaServidor, descobrir_servidor
from src.cmn.processamento import (
    EstadoServidor, ProcessamentoCliente, ProcessamentoServidor,
    STATUS_NOVA, STATUS_DUP, STATUS_FORA_ORDEM, STATUS_ERRO,
)


# UUIDs distintos com os mesmos 64 bits finais para detectar truncamento.
SESSAO_A = UUID('11111111-1111-4111-8111-111111111111')
SESSAO_B = UUID('22222222-2222-4222-8111-111111111111')

class TestSessoes(unittest.TestCase):
    def setUp(self):
        for modulo in ('protocolo', 'descoberta', 'processamento'):
            patcher = patch(f'src.cmn.{modulo}.log')
            patcher.start()
            self.addCleanup(patcher.stop)
        patcher = patch.dict('os.environ', {'SD_LOSS': '0'})
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addr = ('127.0.0.1', 53000)
        self.servidor = ('127.0.0.1', 4000)
        self.sessao = SESSAO_A
        self.estado = EstadoServidor()
        self.sock = Mock()
        self.ui = Mock()

    def test_formatos_com_sessao_e_limites_u64(self):
        for sessao in (UUID(int=0), SESSAO_A, SESSAO_B, UUID(int=(1 << 128) - 1)):
            casos = (
                (P.pack_descoberta(sessao), (1, sessao), 17),
                (P.pack_descoberta_ack(sessao), (2, sessao), 17),
                (P.pack_requisicao(sessao, 1, P.MASK64), (3, sessao, 1, P.MASK64), 33),
                (P.pack_ack(sessao, 1, 2, P.MASK64), (4, sessao, 1, 2, P.MASK64), 41),
            )
            for pacote, esperado, tamanho in casos:
                with self.subTest(esperado=esperado):
                    self.assertEqual(len(pacote), tamanho)
                    self.assertEqual(pacote[1:17], sessao.bytes)
                    self.assertEqual(P.unpack(pacote), esperado)
                    self.assertIsNone(P.unpack(pacote[:-1]))
                    self.assertIsNone(P.unpack(pacote + b'x'))

    def test_rejeita_protocolo_antigo(self):
        for pacote in (b'', b'\x01', b'\x02', b'\xff',
                       struct.pack('!BQQ', 3, 1, 10),
                       struct.pack('!BQQQ', 4, 1, 1, 10),
                       # Rejeita também a versão intermediária com sessão u64.
                       struct.pack('!BQ', 1, 123),
                       struct.pack('!BQ', 2, 123),
                       struct.pack('!BQQQ', 3, 123, 1, 10),
                       struct.pack('!BQQQQ', 4, 123, 1, 1, 10)):
            with self.subTest(pacote=pacote):
                self.assertIsNone(P.unpack(pacote))

    def test_nova_sessao_reutiliza_endereco_e_id_um(self):
        # Cobre tanto confirmação falsa (ACK 1) quanto espera infinita (ACK 3).
        for ultimo_id in (1, 3):
            with self.subTest(ultimo_id=ultimo_id):
                estado = EstadoServidor()
                estado.registrar(self.addr, SESSAO_A)
                for id_req in range(1, ultimo_id + 1):
                    estado.processar(self.addr, SESSAO_A, id_req, 10)
                estado.registrar(self.addr, SESSAO_B)
                status, entrada, _ = estado.processar(self.addr, SESSAO_B, 1, 999)
                self.assertEqual(status, STATUS_NOVA)
                self.assertEqual(entrada.last_req, 1)
                self.assertEqual(estado.total_sum, ultimo_id * 10 + 999)
                self.assertEqual(estado.num_reqs, ultimo_id + 1)
                self.assertEqual(len(estado.clientes), 2)

    def test_descoberta_repetida_preserva_estado(self):
        descoberta = DescobertaServidor(self.estado, self.sock)
        descoberta.tratar(self.addr, self.sessao)
        self.estado.processar(self.addr, self.sessao, 1, 10)
        descoberta.tratar(self.addr, self.sessao)
        status, entrada, _ = self.estado.processar(self.addr, self.sessao, 1, 10)
        self.assertEqual(status, STATUS_DUP)
        self.assertEqual((entrada.last_req, self.estado.total_sum), (1, 10))
        self.sock.sendto.assert_called_with(P.pack_descoberta_ack(self.sessao), self.addr)

    def test_duplicata_antiga_nao_altera_nova_sessao_e_reenvia_snapshot(self):
        proc = ProcessamentoServidor(self.estado, self.sock, self.ui)
        self.estado.registrar(self.addr, SESSAO_A)
        proc.tratar(self.addr, SESSAO_A, 1, 10)
        self.estado.registrar(self.addr, SESSAO_B)
        proc.tratar(self.addr, SESSAO_B, 1, 999)
        proc.tratar(self.addr, SESSAO_A, 1, 10)
        self.sock.sendto.assert_called_with(P.pack_ack(SESSAO_A, 1, 1, 10), self.addr)
        self.assertEqual((self.estado.num_reqs, self.estado.total_sum), (2, 1009))
        proc.tratar(self.addr, SESSAO_B, 2, 1)
        self.sock.sendto.assert_called_with(P.pack_ack(SESSAO_B, 2, 3, 1010), self.addr)

    def test_rejeita_sessao_nao_registrada_no_mesmo_endereco(self):
        self.estado.registrar(self.addr, SESSAO_A)
        self.assertEqual(self.estado.processar(self.addr, SESSAO_B, 1, 999)[0], STATUS_ERRO)
        ProcessamentoServidor(self.estado, self.sock, self.ui).tratar(self.addr, SESSAO_B, 1, 999)
        self.sock.sendto.assert_not_called()
        self.assertEqual((self.estado.num_reqs, self.estado.total_sum), (0, 0))

    def test_mesma_sessao_em_enderecos_distintos(self):
        for addr in (self.addr, ('127.0.0.1', 53001), ('127.0.0.2', 53000)):
            self.estado.registrar(addr, self.sessao)
            self.assertEqual(self.estado.processar(addr, self.sessao, 1, 10)[0], STATUS_NOVA)
        self.assertEqual((self.estado.num_reqs, self.estado.total_sum), (3, 30))

    def test_ordem_e_overflow_continuam_corretos(self):
        self.estado.registrar(self.addr, self.sessao)
        self.assertEqual(self.estado.processar(self.addr, self.sessao, 2, 99)[0], STATUS_FORA_ORDEM)
        self.estado.processar(self.addr, self.sessao, 1, P.MASK64)
        self.estado.processar(self.addr, self.sessao, 2, 1)
        self.assertEqual((self.estado.num_reqs, self.estado.total_sum), (2, 0))

    def test_cliente_ignora_ack_de_outra_sessao_com_mesmo_id(self):
        self.sock.recvfrom.side_effect = [
            (P.pack_ack(SESSAO_A, 1, 1, 10), self.servidor),
            (P.pack_ack(SESSAO_B, 1, 2, 1009), self.servidor),
        ]
        proc = ProcessamentoCliente(self.sock, self.servidor, self.ui, SESSAO_B)
        proc.enviar(999)
        self.assertEqual(self.sock.recvfrom.call_count, 2)
        self.ui.resposta.assert_called_once_with(self.servidor[0], 1, 999, 2, 1009)
        self.assertEqual(proc.proximo_id, 2)

    def test_cliente_preserva_validacao_de_origem_tipo_e_id(self):
        self.sock.recvfrom.side_effect = [
            (b'invalido', self.servidor),
            (P.pack_descoberta_ack(self.sessao), self.servidor),
            (P.pack_ack(self.sessao, 1, 1, 10), self.addr),
            (P.pack_ack(self.sessao, 0, 0, 0), self.servidor),
            (P.pack_ack(self.sessao, 1, 1, 10), self.servidor),
        ]
        ProcessamentoCliente(self.sock, self.servidor, self.ui, self.sessao).enviar(10)
        self.assertEqual(self.sock.recvfrom.call_count, 5)
        self.ui.resposta.assert_called_once_with(self.servidor[0], 1, 10, 1, 10)

    def test_timeout_reenvia_mesma_sessao_e_requisicao(self):
        self.sock.recvfrom.side_effect = [
            socket.timeout(),
            (P.pack_ack(self.sessao, 1, 1, 10), self.servidor),
        ]
        ProcessamentoCliente(self.sock, self.servidor, self.ui, self.sessao).enviar(10)
        envios = self.sock.sendto.call_args_list
        self.assertEqual(len(envios), 2)
        self.assertEqual(envios[0], envios[1])
        self.assertEqual(P.unpack(envios[0].args[0]), (3, self.sessao, 1, 10))

    def test_descoberta_ignora_outra_sessao_e_preserva_id_no_reenvio(self):
        self.sock.recvfrom.side_effect = [
            (P.pack_descoberta_ack(SESSAO_B), self.addr),
            socket.timeout(),
            (P.pack_descoberta_ack(self.sessao), self.servidor),
        ]
        resultado = descobrir_servidor(self.sock, 4000, self.sessao, '127.0.0.1')
        self.assertEqual(resultado, self.servidor)
        self.assertEqual(self.sock.sendto.call_count, 3)
        for envio in self.sock.sendto.call_args_list:
            self.assertEqual(envio.args, (P.pack_descoberta(self.sessao), self.servidor))


if __name__ == '__main__':
    unittest.main()

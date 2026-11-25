"""Integração UDP em loopback; requer permissão de rede local."""

from pathlib import Path
import os
import socket
import subprocess
import sys
import time
import unittest
from uuid import UUID
from unittest.mock import patch

SRC = Path(__file__).resolve().parents[1] / 'src'
sys.path.insert(0, str(SRC.parent))
import src.cmn.protocolo as P


# UUIDs distintos com os mesmos 64 bits finais para detectar truncamento.
SESSAO_A = UUID('11111111-1111-4111-8111-111111111111')
SESSAO_B = UUID('22222222-2222-4222-8111-111111111111')

class TestSessoesUDP(unittest.TestCase):
    def setUp(self):
        patcher = patch('src.cmn.protocolo.log')
        patcher.start()
        self.addCleanup(patcher.stop)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as reserva:
            reserva.bind(('127.0.0.1', 0))
            self.servidor = reserva.getsockname()
        self.proc = subprocess.Popen(
            [sys.executable, '-B', '-m', 'src.servidor', str(self.servidor[1]), '--parte1'],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            cwd=SRC.parent, env=dict(os.environ, SD_LOSS='0'),
        )
        self.addCleanup(self.encerrar_servidor)
        # Confirma prontidão com uma sessão de teste separada, sem somar valores.
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.settimeout(0.2)
            prazo = time.monotonic() + 5
            while True:
                self.assertIsNone(self.proc.poll(), 'Servidor encerrou antes da descoberta')
                probe.sendto(P.pack_descoberta(UUID(int=0)), self.servidor)
                try:
                    pacote, _ = probe.recvfrom(64)
                    self.assertEqual(P.unpack(pacote), (2, UUID(int=0)))
                    break
                except (socket.timeout, ConnectionResetError):
                    if time.monotonic() >= prazo:
                        self.fail('Servidor não respondeu à descoberta em 5 s')

    def encerrar_servidor(self):
        if self.proc.poll() is None:
            self.proc.terminate()
        try:
            self.proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=3)

    def cliente(self, porta=0):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(sock.close)
        sock.bind(('127.0.0.1', porta))
        sock.settimeout(2)
        return sock

    def trocar(self, sock, pacote):
        sock.sendto(pacote, self.servidor)
        resposta, origem = sock.recvfrom(64)
        self.assertEqual(origem, self.servidor)
        return P.unpack(resposta)

    def test_reinicio_reutiliza_porta_e_preserva_deduplicacao_antiga(self):
        antigo = self.cliente()
        porta = antigo.getsockname()[1]
        self.assertEqual(self.trocar(antigo, P.pack_descoberta(SESSAO_A)), (2, SESSAO_A))
        self.assertEqual(self.trocar(antigo, P.pack_requisicao(SESSAO_A, 1, 10)), (4, SESSAO_A, 1, 1, 10))
        antigo.close()

        novo = self.cliente(porta)
        self.assertEqual(self.trocar(novo, P.pack_descoberta(SESSAO_B)), (2, SESSAO_B))
        self.assertEqual(self.trocar(novo, P.pack_requisicao(SESSAO_B, 1, 999)), (4, SESSAO_B, 1, 2, 1009))
        # Datagramas atrasados da sessão anterior não reiniciam a sessão atual.
        self.assertEqual(self.trocar(novo, P.pack_descoberta(SESSAO_A)), (2, SESSAO_A))
        self.assertEqual(self.trocar(novo, P.pack_requisicao(SESSAO_A, 1, 10)), (4, SESSAO_A, 1, 1, 10))
        self.assertEqual(self.trocar(novo, P.pack_descoberta(SESSAO_B)), (2, SESSAO_B))
        self.assertEqual(self.trocar(novo, P.pack_requisicao(SESSAO_B, 1, 999)), (4, SESSAO_B, 1, 2, 1009))
        self.assertEqual(self.trocar(novo, P.pack_requisicao(SESSAO_B, 2, 1)), (4, SESSAO_B, 2, 3, 1010))

    def test_sessao_igual_em_portas_diferentes_tem_estado_independente(self):
        a, b = self.cliente(), self.cliente()
        for cliente in (a, b):
            self.assertEqual(self.trocar(cliente, P.pack_descoberta(SESSAO_A)), (2, SESSAO_A))
        self.assertEqual(self.trocar(a, P.pack_requisicao(SESSAO_A, 1, 10)), (4, SESSAO_A, 1, 1, 10))
        self.assertEqual(self.trocar(b, P.pack_requisicao(SESSAO_A, 1, 20)), (4, SESSAO_A, 1, 2, 30))

    def test_cliente_real_gera_uuid4_e_preserva_sessao_nas_retransmissoes(self):
        # Servidor controlado permite perder confirmações e injetar um ACK antigo.
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as servidor:
            servidor.bind(('127.0.0.1', 0))
            servidor.settimeout(3)
            cliente = subprocess.Popen(
                [sys.executable, '-B', '-m', 'src.cliente',
                 str(servidor.getsockname()[1]), '127.0.0.1'],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, cwd=SRC.parent, env=dict(os.environ, SD_LOSS='0', SD_TIMEOUT_MS='50'),
            )
            try:
                cliente.stdin.write('10\n')
                cliente.stdin.close()
                cliente.stdin = None
                descoberta, origem = servidor.recvfrom(64)
                tipo, sessao = P.unpack(descoberta)
                self.assertEqual(tipo, P.MSG_DESCOBERTA)
                self.assertEqual(sessao.version, 4)
                # O primeiro ACK de descoberta é perdido deliberadamente.
                repetida, mesma_origem = servidor.recvfrom(64)
                self.assertEqual((repetida, mesma_origem), (descoberta, origem))
                servidor.sendto(P.pack_descoberta_ack(sessao), origem)

                requisicao, mesma_origem = servidor.recvfrom(64)
                self.assertEqual(mesma_origem, origem)
                self.assertEqual(P.unpack(requisicao), (3, sessao, 1, 10))
                outra_sessao = UUID(int=sessao.int ^ 1)
                servidor.sendto(P.pack_ack(outra_sessao, 1, 999, 999), origem)
                # Um ACK com ID correto mas sessão diferente não pode concluir o envio.
                repetida, mesma_origem = servidor.recvfrom(64)
                self.assertEqual((repetida, mesma_origem), (requisicao, origem))
                servidor.sendto(P.pack_ack(sessao, 1, 1, 10), origem)
                saida, erro = cliente.communicate(timeout=3)
                self.assertEqual(cliente.returncode, 0, erro)
                self.assertIn('id_req 1 value 10 num_reqs 1 total_sum 10', saida)
                self.assertNotIn('num_reqs 999', saida)
            finally:
                if cliente.poll() is None:
                    cliente.kill()
                cliente.communicate(timeout=3)


if __name__ == '__main__':
    unittest.main()

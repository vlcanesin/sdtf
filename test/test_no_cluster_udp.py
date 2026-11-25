"""Cluster real em processos Linux: multicast, clientes e queda do FE."""
import os
from pathlib import Path
import select
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from uuid import uuid4

from src.cmn import protocolo as P


class TestNoClusterUDP(unittest.TestCase):
    def setUp(self):
        self.pasta = tempfile.TemporaryDirectory()
        self.addCleanup(self.pasta.cleanup)
        self.processos = {}
        self.arquivos = []
        self.sockets = []
        self.ips = ['127.0.0.21', '127.0.0.22', '127.0.0.23']
        # Reserva uma faixa livre para os quatro canais de cada nó.
        self.porta = self.porta_livre()
        self.addCleanup(self.encerrar)
        for ip in self.ips:
            self.iniciar(ip)
        self.esperar_fe(self.ips[-1])
        self.esperar(lambda: all('sincronizado' in self.log(ip) for ip in self.ips[:-1]))

    def porta_livre(self):
        for porta in range(32000, 60000, 4):
            reservas = []
            try:
                for ip in self.ips:
                    for offset in range(4):
                        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                        reservas.append(sock)
                        sock.bind((ip, porta + offset))
                return porta
            except OSError:
                continue
            finally:
                for sock in reservas:
                    sock.close()
        self.fail('Sem faixa UDP livre')

    def iniciar(self, ip, **config):
        arquivo = open(Path(self.pasta.name) / ip, 'a', encoding='utf-8')
        self.arquivos.append(arquivo)
        env = dict(os.environ, SD_IP_LOCAL=ip, SD_PEERS=','.join(self.ips),
                   SD_MULTICAST='1', SD_MULTICAST_GRUPO='239.42.10.20', SD_LOSS='0',
                   SD_BOOTSTRAP_S='0.3', SD_HEARTBEAT_S='0.05', SD_TIMEOUT_FE_S='0.4',
                   SD_TIMEOUT_ELEICAO_S='0.04', SD_ELEICAO_TENTATIVAS='2',
                   SD_SYNC_TIMEOUT_S='0.3', SD_FE_RESPOSTA_S='0.1',
                   SD_NACK_ESPERA_S='0.02', SD_RETRANSMISSAO_S='0.05')
        env.update(config)
        self.processos[ip] = subprocess.Popen(
            [sys.executable, '-u', '-m', 'src.servidor', str(self.porta), '--show_logs'],
            cwd=Path(__file__).resolve().parents[1], env=env,
            stdout=arquivo, stderr=subprocess.STDOUT)

    def log(self, ip):
        return (Path(self.pasta.name) / ip).read_text(encoding='utf-8')

    def esperar(self, condicao, prazo=8):
        fim = time.monotonic() + prazo
        while time.monotonic() < fim:
            if condicao():
                return
            time.sleep(.02)
        self.fail('\n'.join(ip + ':\n' + self.log(ip)[-5000:] for ip in self.processos))

    def cliente(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sockets.append(sock)
        sock.bind(('127.0.0.1', 0))
        sock.settimeout(.1)
        return sock

    def esperar_fe(self, ip):
        sock, sessao = self.cliente(), uuid4()
        def descobriu():
            sock.sendto(P.pack_descoberta(sessao), (ip, self.porta))
            try:
                dados, origem = sock.recvfrom(65535)
                return origem == (ip, self.porta) and P.unpack(dados) == (
                    P.MSG_DESCOBERTA_ACK, sessao)
            except socket.timeout:
                return False
        self.esperar(descobriu)

    def somar(self, fe, pedidos):
        # Todos os pedidos são enviados antes de aguardar qualquer resposta.
        pendentes = {sock: (sessao, id_req, valor) for sock, sessao, id_req, valor in pedidos}
        resultados = []
        fim = time.monotonic() + 8
        while pendentes and time.monotonic() < fim:
            for sock, (sessao, id_req, valor) in pendentes.items():
                sock.sendto(P.pack_requisicao(sessao, id_req, valor), (fe, self.porta))
            prontos, _, _ = select.select(list(pendentes), [], [], .05)
            for sock in prontos:
                dados, origem = sock.recvfrom(65535)
                msg = P.unpack(dados)
                sessao, id_req, _ = pendentes[sock]
                if (origem == (fe, self.porta) and msg and msg[:3] ==
                        (P.MSG_ACK, sessao, id_req)):
                    resultados.append(msg)
                    del pendentes[sock]
        if pendentes:
            self.fail('Pedidos sem ACK:\n' + '\n'.join(self.log(ip)[-4000:]
                                                       for ip in self.processos))
        return resultados

    def derrubar(self, ip, abrupta=False):
        processo = self.processos[ip]
        if abrupta:
            processo.kill()
        else:
            processo.terminate()
        processo.wait(timeout=4)
        self.assertEqual(processo.returncode, -signal.SIGKILL if abrupta else 0,
                         self.log(ip)[-3000:])

    def encerrar(self):
        for processo in self.processos.values():
            if processo.poll() is None:
                processo.terminate()
        for processo in self.processos.values():
            try:
                processo.wait(timeout=4)
            except subprocess.TimeoutExpired:
                processo.kill()
                processo.wait(timeout=2)
        for arquivo in self.arquivos:
            arquivo.close()
        for sock in self.sockets:
            sock.close()

    def test_concorrencia_queda_fe_e_retransmissao(self):
        pedidos = [(self.cliente(), uuid4(), 1, n) for n in range(1, 9)]
        respostas = self.somar(self.ips[-1], pedidos)
        self.assertEqual(sorted(r[3] for r in respostas), list(range(1, 9)))
        self.assertEqual(max(respostas, key=lambda r: r[3])[4], 36)
        self.derrubar(self.ips[-1], abrupta=True)
        self.esperar_fe(self.ips[-2])
        self.esperar(lambda: self.log(self.ips[0]).count('sincronizado') >= 2)
        repetida = self.somar(self.ips[-2], [pedidos[0]])[0]
        original = next(r for r in respostas if r[1] == pedidos[0][1])
        self.assertEqual(repetida, original)
        novos = [(sock, sessao, 2, 10) for sock, sessao, _, _ in pedidos]
        respostas = self.somar(self.ips[-2], novos)
        self.assertEqual(sorted(r[3] for r in respostas), list(range(9, 17)))
        self.assertEqual(max(respostas, key=lambda r: r[3])[4], 116)

    def test_queda_rm_e_retorno(self):
        self.derrubar(self.ips[0])
        pedido = (self.cliente(), uuid4(), 1, 12)
        self.assertEqual(self.somar(self.ips[-1], [pedido])[0][4], 12)
        self.iniciar(self.ips[0])
        self.esperar(lambda: 'sincronizado seq=1' in self.log(self.ips[0]))
        sock, sessao, _, _ = pedido
        self.assertEqual(self.somar(self.ips[-1], [(sock, sessao, 2, 8)])[0][4], 20)

    def test_unico_sobrevivente_e_retorno_a_replicacao(self):
        pedido = (self.cliente(), uuid4(), 1, 7)
        original = self.somar(self.ips[-1], [pedido])[0]
        self.derrubar(self.ips[-1], abrupta=True)
        self.esperar_fe(self.ips[-2])
        self.esperar(lambda: self.log(self.ips[0]).count('sincronizado') >= 2)
        self.derrubar(self.ips[-2], abrupta=True)
        self.esperar_fe(self.ips[0])
        self.assertEqual(self.somar(self.ips[0], [pedido])[0], original)
        sock, sessao, _, _ = pedido
        isolado = self.somar(self.ips[0], [(sock, sessao, 2, 5)])[0]
        self.assertEqual(isolado[3:], (2, 12))
        self.iniciar(self.ips[-1])
        self.esperar(lambda: 'sincronizado seq=2' in self.log(self.ips[-1]))
        self.assertEqual(self.somar(self.ips[0], [(sock, sessao, 2, 5)])[0], isolado)
        self.assertEqual(self.somar(self.ips[0], [(sock, sessao, 3, 8)])[0][3:], (3, 20))

    def test_retorno_rm_recupera_26_sessoes_sem_duplicar(self):
        pedidos = [(self.cliente(), uuid4(), 1, n) for n in range(1, 27)]
        respostas = []
        for pedido in pedidos:
            respostas.extend(self.somar(self.ips[-1], [pedido]))
        self.assertEqual(respostas[-1][3:], (26, 351))
        self.derrubar(self.ips[0], abrupta=True)
        sock, sessao, _, _ = pedidos[-1]
        self.assertEqual(self.somar(self.ips[-1], [(sock, sessao, 2, 1)])[0][3:], (27, 352))
        self.iniciar(self.ips[0])
        self.esperar(lambda: 'sincronizado seq=27' in self.log(self.ips[0]))
        self.assertEqual(self.somar(self.ips[-1], [pedidos[0]])[0], respostas[0])
        self.assertEqual(self.somar(self.ips[-1], [(sock, sessao, 3, 1)])[0][3:], (28, 353))

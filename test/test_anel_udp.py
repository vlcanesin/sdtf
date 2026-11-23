"""Anel real com sockets unicast; não valida heartbeat ou aplicação de somas."""
import socket
import threading
import unittest

from src.cluster.estado import EstadoServidor
from src.cluster.frontend import VisaoCluster
from src.cluster.eleicao.anel import EleicaoAnel, membros_da_visao, epoca_da_visao
from src.utils import ip_para_id


class TestAnelUDP(unittest.TestCase):
    def exercitar(self, ips):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as reserva:
            reserva.bind(('127.0.0.1', 0))
            porta = reserva.getsockname()[1]
        conhecidos = {ip_para_id('127.0.0.1'): True,
                      ip_para_id('127.0.0.2'): True,
                      ip_para_id('127.0.0.3'): False}
        nos, eventos, estados, erros, threads, socks = [], [], [], [], [], []
        def encerrar():
            for no in nos:
                no.parar()
            for t in threads:
                t.join(2)
            for sock in socks:
                sock.close()
        self.addCleanup(encerrar)
        for ip in ips:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            socks.append(sock)
            sock.bind((ip, porta))
            estado, evento = EstadoServidor(), threading.Event()
            estado.instalar_visao(VisaoCluster(1, 1, ip_para_id('127.0.0.1'), conhecidos))
            estados.append(estado)
            eventos.append(evento)
            def eleito(epoca, lider, ativos, estado=estado, evento=evento):
                try:
                    estado.instalar_visao(VisaoCluster(epoca, 1, lider, set(ativos) - {lider}))
                except Exception as exc:
                    erros.append(exc)
                finally:
                    evento.set()
            no = EleicaoAnel(ip_para_id(ip), sock, porta, membros_da_visao(estado),
                            epoca_da_visao(estado), eleito, timeout_ack=0.02, tentativas=1)
            nos.append(no)
            t = threading.Thread(target=no.escutar)
            threads.append(t)
            t.start()
        nos[0].iniciar()
        for evento in eventos:
            self.assertTrue(evento.wait(3), 'Eleição não concluiu')
        self.assertFalse(erros)
        vencedor = max(map(ip_para_id, ips))
        for estado in estados:
            self.assertEqual(estado.visao.frontend, vencedor)
            self.assertEqual(estado.visao.epoca, 2)
            self.assertEqual(set(estado.visao.servidores), set(conhecidos))
            self.assertFalse(estado.visao.servidores[ip_para_id('127.0.0.1')])
        return estados

    def test_elege_maior_ip_incluindo_conhecido_marcado_inativo(self):
        self.exercitar(['127.0.0.2', '127.0.0.3'])

    def test_unico_sobrevivente_se_elege(self):
        self.exercitar(['127.0.0.2'])

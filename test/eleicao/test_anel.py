import argparse
import ipaddress
import signal
import socket
import struct
import threading
import time

from src.cluster.eleicao.heartbeat import Heartbeat
from src.cluster.eleicao.fsm import FSMEleicao
from src.cluster.eleicao.anel import EleicaoAnel, membros_da_visao, epoca_da_visao
from src.cluster.estado import EstadoServidor
from src.cluster.frontend import VisaoCluster
from src.utils import configurar_stderr, log, ip_para_id

MULTICAST_IP = '224.0.0.1'


def interpretar_argumentos():
    p = argparse.ArgumentParser(description='Teste da eleição em anel.')
    p.add_argument('porta_multicast', type=int)
    p.add_argument('estado', type=int, help='estado inicial de FSMEleicao.estado')
    p.add_argument('--ip', default='127.0.0.1', help='IP deste nó')
    p.add_argument('--ips', required=True,
                   help='IPs de todos os nós da visão, separados por vírgula')
    p.add_argument('--fe', required=True, help='IP do FE da visão inicial')
    p.add_argument('--porta_anel', type=int, default=None,
                   help='porta do anel (padrão: porta_multicast + 1)')
    p.add_argument('--iniciar', action='store_true',
                   help='dispara uma eleição ao subir (após --atraso)')
    p.add_argument('--atraso', type=float, default=2.0)
    p.add_argument('--show_logs', action='store_true')
    return p.parse_args()


def socket_grupo(porta, meu_ip):
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(('', porta))
    mreq = struct.pack("4s4s", socket.inet_aton(MULTICAST_IP), socket.inet_aton(meu_ip))
    s.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
    s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(meu_ip))
    return s


class Papel:
    """Um papel em execução: um Event de parada e suas threads."""

    def __init__(self, nome):
        self.nome = nome
        self.parar = threading.Event()
        self.threads = []


    def iniciar(self, alvo, *args):
        t = threading.Thread(target=alvo, args=args, daemon=True)
        self.threads.append(t)
        t.start()

    def encerrar(self, esperar=True):
        self.parar.set()
        if esperar:
            for t in self.threads:
                t.join()
        log(f"[NÓ] papel {self.nome} encerrado")


# --- papéis (FE e RM são stubs: o foco é a eleição) ---------------------

def papel_frontend(args, estado, fsm, eleicao):
    papel = Papel('FE')
    log(f"[FE] ativo; visão={estado.visao}")
    return papel


def papel_replica(args, estado, fsm, eleicao):
    papel = Papel('RM')
    log(f"[RM] ativo; visão={estado.visao}")
    return papel


def papel_eleicao(args, estado, fsm, eleicao):
    papel = Papel('ELEICAO')

    def rodar():
        # Se uma mensagem já arrastou o nó, a eleição está ativa: não inicia outra.
        if not eleicao.ativa:
            eleicao.iniciar(entrar=False)

    papel.iniciar(rodar)
    return papel


FABRICAS = {
    FSMEleicao.Estado.RM: papel_replica,
    FSMEleicao.Estado.ELEICAO: papel_eleicao,
    FSMEleicao.Estado.FE: papel_frontend,
}


def supervisor(args, estado, fsm, eleicao):
    """Mantém exatamente um papel em execução, de acordo com o estado da FSM."""
    atual = None                            # (estado da FSM, Papel)
    try:
        while True:
            e = fsm.estado
            if atual is None or atual[0] != e:
                if atual:
                    atual[1].encerrar()     # só inicia o próximo depois do join
                fabrica = FABRICAS.get(e, papel_eleicao)
                log(f"[NÓ] estado da FSM -> {e!r}; papel {fabrica.__name__}")
                atual = (e, fabrica(args, estado, fsm, eleicao))
            time.sleep(0.1)
    finally:
        if atual:
            atual[1].encerrar()


def main():
    args = interpretar_argumentos()
    configurar_stderr(args.show_logs)
    meu_ip, porta = args.ip, args.porta_multicast
    porta_anel = args.porta_anel or porta + 1
    meu_id = ip_para_id(meu_ip)

    # Topologia inicial = visão (em produção vem do FE).
    ids = {ip_para_id(i) for i in args.ips.split(',')} | {meu_id}
    fe = ip_para_id(args.fe)
    estado = EstadoServidor()
    estado.instalar_visao(VisaoCluster(1, 1, fe, frozenset(ids - {fe})))

    fsm = FSMEleicao()
    fsm.estado = FSMEleicao.Estado(args.estado)

    def entrar_eleicao():
        # ÚNICO ponto que força a FSM para eleição
        try:
            log("Pedindo para a FSM entrar em eleicao")
            fsm.transicao(inicia_eleicao=True)
        except Exception as exc:
            log(f"[NÓ] não foi possível levar a FSM à eleição: {exc}", prefix="WARNG")

    def ao_eleito(epoca, lider, ativos):
        try:
            log("Avisando FSM que a elecao acabou")
            fsm.transicao(eleicao_terminou=True, ganhou_eleicao=(lider==meu_id))
        except Exception as exc:
            log(f"[NÓ] não foi possível tirar FSM da eleição: {exc}", prefix="WARNG")

        # Substitui o FE: instala a visão que o novo FE publicaria.
        estado.instalar_visao(VisaoCluster(epoca, 1, lider, frozenset(ativos) - {lider}))

    sock_mc = socket_grupo(porta, meu_ip)          # só do Heartbeat
    sock_anel = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock_anel.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock_anel.bind((meu_ip, porta_anel))

    eleicao = EleicaoAnel(meu_id, sock_anel, porta_anel,
                          membros_da_visao(estado), epoca_da_visao(estado),
                          ao_eleito=ao_eleito, entrar=entrar_eleicao)
    threading.Thread(target=eleicao.escutar, daemon=True).start()

    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    hb = Heartbeat(fsm, sock_mc, grupo=(MULTICAST_IP, porta))
    threading.Thread(target=hb.run, daemon=True).start()

    if args.iniciar:
        def disparar():
            time.sleep(args.atraso)
            eleicao.iniciar()
        threading.Thread(target=disparar, daemon=True).start()

    try:
        supervisor(args, estado, fsm, eleicao)
    except KeyboardInterrupt:
        pass
    finally:
        eleicao.parar()
        hb.parar()
        for s in (sock_mc, sock_anel):
            s.close()


if __name__ == '__main__':
    main()

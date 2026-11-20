import argparse
import time
import signal
import socket
import struct
import threading

import src.protocolo as P
from src.eleicao.heartbeat import Heartbeat
from src.eleicao.fsm import FSMEleicao
from src.utils import configurar_stderr, log, calcula_id_servidor
from src.estado import EstadoServidor
from src.frontend import Frontend, ConfigFrontend, VisaoCluster
from src.transporte_frontend import (
    TransporteFrontendUDP, endereco_ipv4,
    propagar_por_multicast, enviar_estado_unicast, encaminhar_cluster)
from src.descoberta import (
    DescobertaFrontend, descobrir_frontend, ouvir_cluster)


MULTICAST_IP = '224.0.0.1'


def interpretar_argumentos():
    parser = argparse.ArgumentParser(
        description='Servidor do serviço distribuído de soma.')
    parser.add_argument('porta_multicast_cluster', type=int,
                        help='porta de comunicação multicast do cluster')
    parser.add_argument('porta_multicast_heartbeat', type=int,
                        help='porta de comunicação multicast do heartbeat')
    parser.add_argument('--ip', default='127.0.0.1',
                        help='IP da interface (multicast e unicast)')
    parser.add_argument('estado', type=int,
                        help='estado inicial de FSMEleicao.estado')
    parser.add_argument('--show_logs', action='store_true',
                        help='mantém o stderr visível na tela')
    return parser.parse_args()


def socket_grupo(porta, meu_ip):
    """Socket que recebe o multicast do grupo (wildcard + membership)."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(('', porta))
    mreq = struct.pack("4s4s", socket.inet_aton(MULTICAST_IP), socket.inet_aton(meu_ip))
    s.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
    s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(meu_ip))
    return s


def socket_unicast(porta, meu_ip):
    """Socket do canal do cluster: origem dos envios e destino dos unicasts."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind((meu_ip, porta))
    s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(meu_ip))
    return s


class InterfaceTeste:
    """Interface mínima exigida pelo Frontend."""
    def evento(self, nome, **dados):
        log(f"[FE] {nome}: {dados}")

    def requisicao(self, *args):
        log(f"[FE] requisicao: {args}")


class Papel:
    """Um papel em execução: um Event de parada e suas threads."""

    def __init__(self, nome):
        self.nome = nome
        self.parar = threading.Event()
        self.threads = []
        self.frontend = None

    def iniciar(self, alvo, *args):
        t = threading.Thread(target=alvo, args=args, daemon=True)
        self.threads.append(t)
        t.start()

    def encerrar(self):
        self.parar.set()
        if self.frontend is not None:
            self.frontend.suspender()      # já faz join das threads de requisição
        for t in self.threads:
            t.join()
        log(f"[NÓ] papel {self.nome} encerrado")


def papel_frontend(args, sock_cl, sock_uc, estado, fsm=None):
    papel = Papel('FE')
    meu_ip, porta = args.ip, args.porta_multicast_cluster
    meu_id = calcula_id_servidor(meu_ip)

    sock_clientes = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock_clientes.bind((meu_ip, 0))

    transporte = TransporteFrontendUDP(
        sock_clientes,
        enviar_operacao=lambda op: log(f"[FE] enviar_operacao (stub): {op}"),
        enviar_estado=enviar_estado_unicast(sock_uc, endereco_ipv4(porta)),
        propagar_topologia=propagar_por_multicast(sock_uc, (MULTICAST_IP, porta)))

    frontend = Frontend(transporte, InterfaceTeste(), ConfigFrontend(), estado=estado)
    papel.frontend = frontend

    # A época sobe a cada promoção, para os RMs rejeitarem visões do FE anterior.
    anterior = estado.visao
    epoca = anterior.epoca + 1 if anterior else 1
    frontend.ativar(VisaoCluster(epoca, 1, meu_id, frozenset()))

    descoberta_fe = DescobertaFrontend(frontend)

    def receptor():
        sock_cl.settimeout(0.1)
        while not papel.parar.is_set():
            try:
                data, addr = sock_cl.recvfrom(65535)
            except (socket.timeout, ConnectionResetError):
                continue
            if addr == (meu_ip, porta):
                continue                   # eco do meu próprio multicast
            encaminhar_cluster(descoberta_fe, data, addr)

#    def temporizador():
#        while not papel.parar.wait(0.5):
#            frontend.verificar_timeouts()

    papel.iniciar(receptor)
#    papel.iniciar(temporizador)
    return papel


def papel_eleicao(args, sock_cl, sock_uc, estado, fsm):
    """Placeholder: no futuro executa a eleição. Por ora só espera a FSM sair do estado."""
    papel = Papel('ELEICAO')

    def rodar():
        log(f"[ELEICAO] iniciada (estado={fsm.estado!r}); ainda não implementada")
        log(f"estado dump: {estado}")
        while not papel.parar.wait(0.1):
            pass

    papel.iniciar(rodar)
    return papel


def papel_replica(args, sock_cl, sock_uc, estado, fsm):
    papel = Papel('RM')

    def ao_sincronizar(confirmacao, origem):
        log(f"[RM] sincronizado {confirmacao}; confirmação ao FE {origem} ainda não implementada")

    def rodar():
        fe = descobrir_frontend(
            [sock_uc, sock_cl], args.porta_multicast_cluster, estado, sock_uc,
            ao_sincronizar=ao_sincronizar,
            desistir=lambda: papel.parar.is_set()
                             or fsm.estado != FSMEleicao.Estado.RM)
        if fe is None:
            return                          # deixou de ser RM durante a descoberta
        log(f"[RM] FE em {fe}; visão={estado.visao}")
        for sock in (sock_uc, sock_cl):
            papel.iniciar(ouvir_cluster, sock, estado, papel.parar, ao_sincronizar)

    papel.iniciar(rodar)
    return papel


_PAPEIS = {
    FSMEleicao.Estado.RM: papel_replica,
    FSMEleicao.Estado.ELEICAO: papel_eleicao,
    FSMEleicao.Estado.FE: papel_frontend,
}


def supervisor(args, fsm, sock_cl, sock_uc, estado):
    """Mantém exatamente um papel em execução, de acordo com o estado da FSM."""
    atual = None                            # (estado da FSM, Papel)
    try:
        while True:
            e = fsm.estado
            if atual is None or atual[0] != e:
                if atual:
                    atual[1].encerrar()     # só inicia o próximo depois do join
                fabrica = _PAPEIS.get(e, papel_eleicao)
                log(f"[NÓ] estado da FSM -> {e!r}; papel {fabrica.__name__}")
                atual = (e, fabrica(args, sock_cl, sock_uc, estado, fsm))
            time.sleep(0.1)
    finally:
        if atual:
            atual[1].encerrar()


def main():
    args = interpretar_argumentos()
    configurar_stderr(args.show_logs)
    meu_ip = args.ip

    # --- multicast do Heartbeat ---
    sock_hb = socket_grupo(args.porta_multicast_heartbeat, meu_ip)
    log(f"Socket UDP multicast vinculado a {sock_hb.getsockname()}")

    # --- canal do cluster (descoberta, topologia, estado) ---
    sock_cl = socket_grupo(args.porta_multicast_cluster, meu_ip)
    sock_uc = socket_unicast(args.porta_multicast_cluster, meu_ip)
    parar = threading.Event()

    signal.signal(signal.SIGTERM,
                  lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))

    estado = EstadoServidor()

    fsm = FSMEleicao()
    fsm.estado = FSMEleicao.Estado(args.estado)

    hb = Heartbeat(fsm, sock_hb, grupo=(MULTICAST_IP, args.porta_multicast_heartbeat))
    threading.Thread(target=hb.run, daemon=True).start()

    try:
        supervisor(args, fsm, sock_cl, sock_uc, estado)
    except KeyboardInterrupt:
        pass
    finally:
        hb.parar()
        for s in (sock_hb, sock_cl, sock_uc):
            s.close()


if __name__ == '__main__':
    main()

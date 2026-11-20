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
    parser.add_argument('porta_multicast', type=int,
                        help='porta de comunicação multicast')
    parser.add_argument('--ip', default='127.0.0.1',
                        help='IP da interface (multicast e unicast)')
    parser.add_argument('estado', type=int,
                        help='estado inicial de FSMEleicao.estado')
    parser.add_argument('--papel', choices=['fe', 'rm'], default='rm',
                        help='fe: frontend (responde descobertas); '
                             'rm: replica manager (descobre o FE)')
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


def rodar_frontend(args, sock_cl, sock_uc, parar):
    meu_ip = args.ip
    porta = args.porta_multicast

    sock_clientes = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock_clientes.bind((meu_ip, 0))

    transporte = TransporteFrontendUDP(
        sock_clientes,
        enviar_operacao=lambda op: log(f"[FE] enviar_operacao (stub): {op}"),
        enviar_estado=enviar_estado_unicast(sock_uc, endereco_ipv4(porta)),
        propagar_topologia=propagar_por_multicast(sock_uc, (MULTICAST_IP, porta)))

    frontend = Frontend(transporte, InterfaceTeste(), ConfigFrontend(),
                        estado=EstadoServidor())
    frontend.ativar(VisaoCluster(1, 1, calcula_id_servidor(meu_ip), frozenset()))
    descoberta_fe = DescobertaFrontend(frontend)

    def receptor():
        sock_cl.settimeout(1.0)
        while not parar.is_set():
            try:
                data, addr = sock_cl.recvfrom(65535)
            except (socket.timeout, ConnectionResetError):
                continue
            if addr[0] == meu_ip and addr[1] == porta:
                continue                       # eco do meu próprio multicast
            encaminhar_cluster(descoberta_fe, data, addr)

#    def temporizador():
#        while not parar.wait(0.5):
#            frontend.verificar_timeouts()      # reenvia topologia pendente, expulsa RMs mudos

    threading.Thread(target=receptor, daemon=True).start()
#    threading.Thread(target=temporizador, daemon=True).start()
    return frontend


def rodar_replica(args, sock_cl, sock_uc, parar):
    estado = EstadoServidor()

    def ao_sincronizar(confirmacao, origem):
        # Falta a mensagem RM -> FE; por ora só registra (época, visão, seq).
        log(f"[RM] sincronizado {confirmacao}; confirmação ao FE {origem} ainda não implementada")

    # 1) Descoberta bloqueante (ainda sem ouvintes: a thread de sock_uc só sobe depois).
    fe = descobrir_frontend([sock_uc, sock_cl], args.porta_multicast, estado, sock_uc,
                            destino=MULTICAST_IP, ao_sincronizar=ao_sincronizar)
    log(f"[RM] FE em {fe}; visão={estado.visao}")

    # 2) Ouvintes: unicast (ESTADO/ACK) e multicast (topologia).
    for sock in (sock_uc, sock_cl):
        threading.Thread(target=ouvir_cluster,
                         args=(sock, estado, parar, ao_sincronizar),
                         daemon=True).start()
    return estado


def main():
    args = interpretar_argumentos()
    configurar_stderr(args.show_logs)
    meu_ip = args.ip

    # --- multicast do Heartbeat (inalterado) ---
    sock_mc = socket_grupo(args.porta_multicast, meu_ip)
    log(f"Socket UDP multicast vinculado a {sock_mc.getsockname()}")

    # --- canal do cluster (descoberta, topologia, estado) ---
    sock_cl = socket_grupo(args.porta_multicast, meu_ip)
    sock_uc = socket_unicast(args.porta_multicast, meu_ip)
    parar = threading.Event()

    signal.signal(signal.SIGTERM,
                  lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))

    fsm = FSMEleicao()
    fsm.estado = FSMEleicao.Estado(args.estado)

    hb = Heartbeat(fsm, sock_mc, grupo=(MULTICAST_IP, args.porta_multicast))
    threading.Thread(target=hb.run, daemon=True).start()

    if args.papel == 'fe':
        rodar_frontend(args, sock_cl, sock_uc, parar)
    else:
        rodar_replica(args, sock_cl, sock_uc, parar)

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        parar.set()
        hb.parar()
        for s in (sock_mc, sock_cl, sock_uc):
            s.close()


if __name__ == '__main__':
    main()

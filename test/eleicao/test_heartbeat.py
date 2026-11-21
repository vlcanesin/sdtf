import argparse
import time
import signal
import socket
import struct
import threading
import sys

import src.cmn.protocolo as P
from src.cluster.eleicao.heartbeat import Heartbeat
from src.cluster.eleicao.fsm import FSMEleicao
from src.utils import configurar_stderr, log


MULTICAST_IP = '224.0.0.1'

def interpretar_argumentos():
    parser = argparse.ArgumentParser(
        description='Servidor do serviço distribuído de soma.'
    )

    # Porta multicast
    parser.add_argument(
        'porta_multicast',
        type=int,
        help='porta de comunicação multicast'
    )

    parser.add_argument(
        '--ip', 
        default='127.0.0.1', 
        help='IP da interface (multicast e unicast)'
    )

    # Estado inicial da FSM
    parser.add_argument(
        'estado',
        type=int,
        help="estado inicial de FSMEleicao.estado"
    )

    parser.add_argument(
        '--show_logs',
        action='store_true',
        help='mantém o stderr visível na tela (sem redirecionamento)'
    )

    return parser.parse_args()


def main():
    args = interpretar_argumentos()
    configurar_stderr(args.show_logs)

    meu_ip = args.ip

    # --- multicast: compartilha a porta do grupo ---
    sock_mc = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    sock_mc.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock_mc.bind(('', args.porta_multicast))   
    
    mreq = struct.pack("4s4s", socket.inet_aton(MULTICAST_IP), socket.inet_aton(meu_ip))
    sock_mc.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
    sock_mc.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(meu_ip))
    log(f"Socket UDP multicast vinculado a {sock_mc.getsockname()}")

    # Converte o sinal SIGTERM em uma interrupção para encerrar o servidor.
    signal.signal(
        signal.SIGTERM,
        lambda *_: (_ for _ in ()).throw(KeyboardInterrupt())
    )

    fsm = FSMEleicao()
    fsm.estado = FSMEleicao.Estado(args.estado)

    # Teste local
    hb = Heartbeat(fsm, sock_mc, grupo=(MULTICAST_IP, args.porta_multicast))
    threading.Thread(target = hb.run, daemon = True).start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        sock_mc.close()
        hb.parar()


# Executa a função principal somente se o arquivo for executado diretamente.
if __name__ == '__main__':
    main()

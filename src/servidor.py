# Servidor do serviço distribuído de soma.
# Uso: python3 servidor.py <porta> [--show_logs]

import argparse
import signal
import socket
import sys

import protocolo as P
from descoberta import DescobertaServidor
from interface import InterfaceServidor
from processamento import EstadoServidor, ProcessamentoServidor
from utils import configurar_stderr


def interpretar_argumentos():
    """Define e interpreta os argumentos de linha de comando."""

    parser = argparse.ArgumentParser(
        description='Servidor do serviço distribuído de soma.'
    )

    # Porta usada na comunicação.
    parser.add_argument(
        'porta',
        type=int,
        help='porta de comunicação'
    )

    # Não altera nada: o stderr permanece como está.
    parser.add_argument(
        '--show_logs',
        action='store_true',
        help='mantém o stderr visível na tela (sem redirecionamento)'
    )

    return parser.parse_args()


def main():
    """Inicializa o servidor e gerencia o recebimento das mensagens."""

    args = interpretar_argumentos()
    configurar_stderr(args.show_logs)

    # Cria um socket UDP para comunicação com os clientes.
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    # Permite reutilizar o endereço local.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    try:
        # Aumenta o buffer de recepção para 16 MiB.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16 * 1024 * 1024)
    except OSError:
        # Continua caso o sistema não permita alterar o buffer.
        pass

    # Vincula o socket à porta informada.
    sock.bind(('', args.porta))

    # Inicializa o estado interno do servidor.
    estado = EstadoServidor()

    # Cria a interface de monitoramento do servidor.
    ui = InterfaceServidor()

    # Inicializa o serviço de descoberta de servidores.
    descoberta = DescobertaServidor(estado, sock)

    # Inicializa o processamento das requisições recebidas.
    processamento = ProcessamentoServidor(estado, sock, ui)

    # Converte o sinal SIGTERM em uma interrupção para encerrar o servidor.
    signal.signal(
        signal.SIGTERM,
        lambda *_: (_ for _ in ()).throw(KeyboardInterrupt())
    )

    # Inicia e exibe a interface do servidor.
    ui.start()
    ui.inicio()

    # Armazena referências aos métodos usados no recebimento e na decodificação.
    recv = sock.recvfrom
    unpack = P.unpack

    try:
        # Mantém o servidor recebendo mensagens continuamente.
        while True:
            data, addr = recv(64)

            # Decodifica a mensagem recebida.
            msg = unpack(data)

            # Ignora mensagens inválidas.
            if msg is None:
                continue

            # Encaminha requisições de soma para o processamento.
            if msg[0] == P.MSG_REQUISICAO:
                processamento.tratar(addr, msg[1], msg[2], msg[3])

            # Encaminha mensagens de descoberta.
            elif msg[0] == P.MSG_DESCOBERTA:
                descoberta.tratar(addr, msg[1])

    except KeyboardInterrupt:
        # Encerra o loop quando ocorre uma interrupção.
        pass

    finally:
        # Para a interface e fecha o socket ao encerrar.
        ui.stop()
        sock.close()


# Executa a função principal somente se o arquivo for executado diretamente.
if __name__ == '__main__':
    main()

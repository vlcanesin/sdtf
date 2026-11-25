# Servidor do serviço distribuído de soma.
# Uso na raiz: python3 -m src.servidor <porta> [--show_logs]

import argparse
import signal
import socket
import sys

import src.cmn.protocolo as P
from src.cmn.descoberta import DescobertaServidor
from src.cmn.interface import InterfaceServidor
from src.cmn.processamento import EstadoServidor, ProcessamentoServidor
from src.utils import configurar_stderr, log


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
    parser.add_argument('--parte1', action='store_true',
                        help='executa o servidor original, sem cluster')

    return parser.parse_args()


def main():
    """Executa o cluster; --parte1 preserva a execução e os testes originais."""
    args = interpretar_argumentos()
    configurar_stderr(args.show_logs)
    if args.parte1:
        return executar_parte1(args)

    from src.cluster.no import NoCluster
    from src.cmn.interface import InterfaceFE, InterfaceRM

    ui_fe, ui_rm = InterfaceFE(), InterfaceRM()
    no = NoCluster(args.porta, ui_fe, ui_rm)
    signal.signal(signal.SIGTERM, lambda *_: no.parar.set())
    ui_fe.start()
    ui_rm.start()
    try:
        no.run()
    except KeyboardInterrupt:
        pass
    finally:
        ui_fe.stop()
        ui_rm.stop()


def executar_parte1(args):
    """Inicializa o servidor da Parte 1 e recebe mensagens de clientes."""
    log(f"Iniciando servidor UDP na porta {args.porta}")

    # Cria um socket UDP para comunicação com os clientes.
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    # Permite reutilizar o endereço local.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    try:
        # Aumenta o buffer de recepção para 16 MiB.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16 * 1024 * 1024)
        log("Solicitado buffer de recepção de 16 MiB")
    except OSError as exc:
        # Continua caso o sistema não permita alterar o buffer.
        log(f"Não foi possível ajustar o buffer de recepção: {exc}", prefix="WARNG")

    # Vincula o socket à porta informada.
    sock.bind(('', args.porta))
    log(f"Socket UDP vinculado a {sock.getsockname()}")

    # Inicializa o estado interno do servidor.
    estado = EstadoServidor()
    log("Estado do servidor inicializado: num_reqs=0, total_sum=0", prefix="TRACE")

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
    log("Servidor pronto, aguardando mensagens de descoberta e requisições")

    try:
        # Mantém o servidor recebendo mensagens continuamente.
        while True:
            data, addr = recv(64)
            log(f"Datagrama recebido de {addr}: {len(data)} byte(s)", prefix="TRACE")

            # Decodifica a mensagem recebida.
            msg = unpack(data)

            # Ignora mensagens inválidas.
            if msg is None:
                log(f"Datagrama inválido descartado: origem={addr}, tamanho={len(data)}", prefix="WARNG")
                continue

            # Encaminha requisições de soma para o processamento.
            if msg[0] == P.MSG_REQUISICAO:
                log(f"Encaminhando REQUISICAO ao processamento: cliente={addr}, sessão={msg[1]}, id_req={msg[2]}, valor={msg[3]}", prefix="TRACE")
                processamento.tratar(addr, msg[1], msg[2], msg[3])

            # Encaminha mensagens de descoberta.
            elif msg[0] == P.MSG_DESCOBERTA:
                log(f"Encaminhando DESCOBERTA: cliente={addr}, sessão={msg[1]}", prefix="TRACE")
                descoberta.tratar(addr, msg[1])

            else:
                log(f"Tipo de mensagem não esperado pelo servidor: origem={addr}, tipo={msg[0]}", prefix="WARNG")

    except KeyboardInterrupt:
        # Encerra o loop quando ocorre uma interrupção.
        log("Interrupção recebida; encerrando servidor")

    finally:
        # Para a interface e fecha o socket ao encerrar.
        log("Encerrando interface e fechando socket UDP")
        ui.stop()
        sock.close()
        log("Servidor encerrado")


# Executa a função principal somente se o arquivo for executado diretamente.
if __name__ == '__main__':
    main()

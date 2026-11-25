#!/usr/bin/env python3
# Cliente do serviço distribuído de soma.
# Uso na raiz: python3 -m src.cliente <porta> [endereco_de_descoberta] [--show_logs]

import argparse
import queue
import socket
import sys
import threading
import uuid

from src.utils import configurar_stderr, log, criar_socket_udp
from src.cmn.descoberta import descobrir_servidor
from src.cmn.interface import InterfaceCliente
from src.cmn.processamento import ProcessamentoCliente
import src.cmn.protocolo as P
from src.config import parametros_cliente

# Define o tempo limite de espera em segundos (padrão: 50 ms).
TIMEOUT, MAX_TIMEOUTS = parametros_cliente()


def interpretar_argumentos():
    """Define e interpreta os argumentos de linha de comando."""

    parser = argparse.ArgumentParser(
        description='Cliente do serviço distribuído de soma.'
    )

    # Porta usada na descoberta e na comunicação com o servidor.
    parser.add_argument(
        'porta',
        type=int,
        help='porta de comunicação'
    )

    # Endereços de descoberta opcionais (padrão: broadcast).
    parser.add_argument(
        'destino',
        nargs='?',
        default=None,
        help='endereço(s) de descoberta, separados por vírgula '
             '(padrão: 255.255.255.255)'
    )

    # Não altera nada: o stderr permanece como está.
    parser.add_argument(
        '--show_logs',
        action='store_true',
        help='mantém o stderr visível na tela (sem redirecionamento)'
    )

    return parser.parse_args()


def montar_argumentos_descoberta(destino):
    """Devolve os kwargs de destino para descobrir_servidor.

    Sem destino, não passa nada e vale o padrão da função (broadcast).
    Com um IP, passa a string; com vários, passa a lista.
    """

    if not destino:
        return {}
    destinos = [d.strip() for d in destino.split(',') if d.strip()]
    if not destinos:
        return {}
    return {'destino': destinos[0] if len(destinos) == 1 else destinos}


def thread_leitura(fila, ui):
    """Lê números da entrada padrão, valida e os coloca na fila."""

    try:
        # Continua lendo enquanto houver entrada disponível.
        while True:
            linha = sys.stdin.readline()

            # Encerra a leitura quando recebe EOF (Ctrl+D).
            if linha == '':
                break

            # Remove espaços e quebras de linha.
            linha = linha.strip()

            # Ignora linhas vazias.
            if not linha:
                continue

            try:
                # Converte a entrada para um número inteiro.
                valor = int(linha)
            except ValueError:
                # Informa quando a entrada não é um número inteiro.
                ui.erro(f'"{linha}" nao e um inteiro')
                continue

            # Aceita apenas inteiros positivos de até 64 bits.
            if not 1 <= valor <= P.MASK64:
                ui.erro('o numero deve ser inteiro positivo (ate 64 bits)')
                continue

            # Adiciona o número à fila para processamento.
            # A fila limitada controla o fluxo quando está cheia.
            fila.put(valor)

    finally:
        # Sinaliza o fim da leitura para a thread principal.
        fila.put(None)


def main():
    """Configura o cliente, encontra o servidor e envia os números."""

    args = interpretar_argumentos()
    configurar_stderr(args.show_logs)

    sock = criar_socket_udp(porta=0, broadcast=True)

    # Inicializa e exibe a interface do cliente.
    ui = InterfaceCliente()
    ui.start()

    try:
        # Uma sessão por execução; descoberta e retransmissões reutilizam este ID.
        sessao = uuid.uuid4()
        log(f"Sessão do cliente: {sessao}")

        # Sem destino: usa o padrão de descobrir_servidor (255.255.255.255).
        destino_kw = montar_argumentos_descoberta(args.destino)

        # ---- Fase de descoberta ----

        # Localiza um servidor disponível na rede.
        servidor = descobrir_servidor(sock, args.porta, sessao, **destino_kw)

        # Informa na interface o endereço do servidor encontrado.
        ui.servidor_encontrado(servidor[0])

        # ---- Fase de processamento ----

        # Inicializa o envio de números e o tratamento das respostas.
        proc = ProcessamentoCliente(
            sock, servidor, ui, sessao, TIMEOUT,
            redescobrir=lambda: descobrir_servidor(
                sock, args.porta, sessao, **destino_kw),
            max_timeouts=MAX_TIMEOUTS,
        )

        # Cria uma fila limitada para armazenar os números digitados.
        fila = queue.Queue(maxsize=10000)

        # Inicia uma thread dedicada à leitura da entrada.
        threading.Thread(
            target=thread_leitura,
            args=(fila, ui),
            name='leitura',
            daemon=True
        ).start()

        # Processa os números da fila até receber o sinal de encerramento.
        while True:
            valor = fila.get()

            # Encerra o processamento quando a leitura termina.
            if valor is None:
                break

            # Envia o número para o servidor.
            proc.enviar(valor)

    except KeyboardInterrupt:
        # Permite encerrar o cliente com Ctrl+C.
        pass

    finally:
        # Encerra a interface e fecha o socket.
        # Futuramente, esta etapa também poderá avisar o manager (EXIT).
        ui.stop()
        sock.close()


# Executa a função principal somente quando o arquivo é iniciado diretamente.
if __name__ == '__main__':
    main()

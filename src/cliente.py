#!/usr/bin/env python3
# Cliente do serviço distribuído de soma.
# Uso: python3 cliente.py <porta> [endereco_de_descoberta] [--show_logs]

import argparse
import os
import queue
import socket
import sys
import threading
import uuid

from utils import configurar_stderr, log
from descoberta import descobrir_servidor
from interface import InterfaceCliente
from processamento import ProcessamentoCliente, TIMEOUT_PADRAO
import protocolo as P

# Define o tempo limite de espera em segundos (padrão: 50 ms).
TIMEOUT = float(os.environ.get('SD_TIMEOUT_MS', str(TIMEOUT_PADRAO * 1000))) / 1000.0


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

    # Endereço de descoberta opcional (padrão: broadcast).
    parser.add_argument(
        'destino',
        nargs='?',
        default='255.255.255.255',
        help='endereço de descoberta (padrão: 255.255.255.255)'
    )

    # Não altera nada: o stderr permanece como está.
    parser.add_argument(
        '--show_logs',
        action='store_true',
        help='mantém o stderr visível na tela (sem redirecionamento)'
    )

    return parser.parse_args()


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

    # Cria um socket UDP para comunicação com o servidor.
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    # Permite enviar mensagens de broadcast na rede.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)

    # Associa o socket a uma porta local escolhida automaticamente.
    sock.bind(('', 0))

    # Inicializa e exibe a interface do cliente.
    ui = InterfaceCliente()
    ui.start()

    try:
        # Uma sessão por execução; descoberta e retransmissões reutilizam este ID.
        sessao = uuid.uuid4()
        log(f"Sessão do cliente: {sessao}")

        # ---- Fase de descoberta ----

        # Localiza um servidor disponível na rede.
        servidor = descobrir_servidor(sock, args.porta, sessao, args.destino)

        # Informa na interface o endereço do servidor encontrado.
        ui.servidor_encontrado(servidor[0])

        # ---- Fase de processamento ----

        # Inicializa o envio de números e o tratamento das respostas.
        proc = ProcessamentoCliente(
            sock, servidor, ui, sessao, TIMEOUT,
            redescobrir=lambda: descobrir_servidor(sock, args.porta, sessao, args.destino),
            max_timeouts=int(os.environ.get('SD_REDESCOBERTA_TENTATIVAS', '3')),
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

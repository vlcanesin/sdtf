"""
protocolo.py - Formato das mensagens da aplicação sobre UDP (compartilhado
entre cliente e servidor).

Mensagens (binárias, big-endian, tamanho fixo => parsing barato):

  DESCOBERTA      : [tipo=1]                                   (broadcast)
  DESCOBERTA_ACK  : [tipo=2]                                   (unicast)
  REQUISICAO      : [tipo=3][id_req:u64][valor:u64]
  ACK             : [tipo=4][id_req:u64][num_reqs:u64][total_sum:u64]

No ACK, id_req é o ÚLTIMO id processado para aquele cliente (que coincide com
o id da requisição quando ela acabou de ser processada ou é duplicata).
"""

import os
import random
import struct

from utils import log

# Identificadores dos tipos de mensagem do protocolo.
MSG_DESCOBERTA = 1
MSG_DESCOBERTA_ACK = 2
MSG_REQUISICAO = 3
MSG_ACK = 4

# Máscara para limitar valores ao intervalo de um inteiro sem sinal de 64 bits.
MASK64 = (1 << 64) - 1

# Define os formatos binários das requisições e dos ACKs.
# ! = big-endian; B = 1 byte; Q = inteiro sem sinal de 64 bits.
_REQ = struct.Struct('!BQQ')
_ACK = struct.Struct('!BQQQ')


def pack_descoberta():
    """Cria a mensagem binária usada para descobrir servidores."""

    # Retorna um byte contendo o tipo da mensagem.
    return bytes([MSG_DESCOBERTA])


def pack_descoberta_ack():
    """Cria a mensagem binária de confirmação da descoberta."""

    # Retorna um byte contendo o tipo de confirmação.
    return bytes([MSG_DESCOBERTA_ACK])


def pack_requisicao(id_req, valor):
    """Codifica o ID e o valor em uma mensagem binária de requisição."""

    # Empacota o tipo, o ID e o valor no formato definido pelo protocolo.
    return _REQ.pack(MSG_REQUISICAO, id_req, valor)


def pack_ack(id_req, num_reqs, total_sum):
    """Codifica a confirmação e os totais atuais em uma mensagem binária."""

    # Empacota o tipo, o último ID processado, a quantidade e a soma total.
    return _ACK.pack(MSG_ACK, id_req, num_reqs, total_sum)


def unpack(data):
    """Decodifica uma mensagem válida ou retorna None se o formato for inválido."""

    # Rejeita mensagens vazias.
    if not data:
        return None

    # Lê o primeiro byte para identificar o tipo da mensagem.
    t = data[0]

    # Verifica o tipo e o tamanho antes de decodificar uma requisição.
    if t == MSG_REQUISICAO and len(data) == _REQ.size:
        log(f"MSG_REQUISICAO: {_REQ.unpack(data)}")
        return _REQ.unpack(data)

    # Verifica o tipo e o tamanho antes de decodificar um ACK.
    if t == MSG_ACK and len(data) == _ACK.size:
        log(f"MSG_ACK: {_ACK.unpack(data)}")
        return _ACK.unpack(data)

    # Aceita mensagens de descoberta somente com um byte.
    if t in (MSG_DESCOBERTA, MSG_DESCOBERTA_ACK) and len(data) == 1:
        log("MSG_DESCOBERTA" if t == MSG_DESCOBERTA else "MSG_DESCOBERTA_ACK")
        return (t,)

    # Rejeita mensagens com tipo desconhecido ou tamanho incorreto.
    log("Mensagem inválida")
    return None


def make_sender(sock):
    """
    Retorna uma função de envio de pacotes UDP.
    Permite simular perdas de pacotes por meio da variável de ambiente SD_LOSS.
    """

    try:
        # Lê a probabilidade de perda configurada no ambiente.
        p = float(os.environ.get('SD_LOSS', '0') or 0)
    except ValueError:
        # Usa zero se o valor configurado não for numérico.
        p = 0.0

    # Usa o envio original quando a simulação de perdas está desativada.
    if p <= 0:
        log(f"SD_LOSS <= 0, retornando sendto original")
        return sock.sendto

    # Armazena a função que gera números aleatórios.
    rnd = random.random

    def lossy(data, addr):
        """Simula a perda de pacotes antes de enviá-los pelo socket."""

        # Descarta o pacote aleatoriamente conforme a probabilidade configurada.
        if rnd() < p:
            return len(data)

        # Envia o pacote normalmente quando ele não é descartado.
        return sock.sendto(data, addr)

    # Retorna a função de envio com simulação de perdas ativada.
    log(f"SD_LOSS={p}, retornando função lossy")
    return lossy

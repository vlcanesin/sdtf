"""
protocolo.py - Formato das mensagens da aplicação sobre UDP (compartilhado
entre cliente e servidor).

Mensagens (binárias, big-endian, tamanho fixo => parsing barato):

  DESCOBERTA      : [tipo=1][sessao:uuid16]                         (broadcast)
  DESCOBERTA_ACK  : [tipo=2][sessao:uuid16]                         (unicast)
  REQUISICAO      : [tipo=3][sessao:uuid16][id_req:u64][valor:u64]
  ACK             : [tipo=4][sessao:uuid16][id_req:u64][num_reqs:u64][total_sum:u64]

A sessão é um objeto UUID no código e ocupa 16 bytes no pacote (UUID.bytes).

No ACK, id_req é o ÚLTIMO id processado para aquele cliente (que coincide com
o id da requisição quando ela acabou de ser processada ou é duplicata).
"""

import os
import random
import struct
from uuid import UUID
from enum import IntEnum, global_enum

from src.utils import log

# Identificadores dos tipos de mensagem do protocolo.
Mensagem = global_enum(
    IntEnum("Mensagem", [
        "MSG_DESCOBERTA",
        "MSG_DESCOBERTA_ACK",
        "MSG_REQUISICAO",
        "MSG_ACK",

        "MSG_DESCOBERTA_FE",
        "MSG_DESCOBERTA_FE_ACK",  # Também é utilizado para propagara a tabela de servidores
        "MSG_HB_FE",

        "MSG_ANEL",
        "MSG_ANEL_ACK",
    ], start=1)
)

# Traduz o enum em constantes para o linter não reclamar:
(
    MSG_DESCOBERTA,
    MSG_DESCOBERTA_ACK,
    MSG_REQUISICAO,
    MSG_ACK,

    MSG_DESCOBERTA_FE,
    MSG_DESCOBERTA_FE_ACK,
    MSG_HB_FE,

    MSG_ANEL,
    MSG_ANEL_ACK,
) = Mensagem

# Máscara para limitar valores ao intervalo de um inteiro sem sinal de 64 bits.
MASK64 = (1 << 64) - 1

# Define os formatos binários, todos com o identificador da sessão.
# ! = big-endian; B = 1 byte; 16s = UUID; Q = inteiro sem sinal de 64 bits.
_DESCOBERTA = struct.Struct('!B16s')
_REQ = struct.Struct('!B16sQQ')
_ACK = struct.Struct('!B16sQQQ')
_HB = struct.Struct('!B')
_HB_ACK = struct.Struct('!BB')
_DESCOBERTA_FE = struct.Struct('!B')


def pack_descoberta(sessao):
    """Cria a mensagem binária usada para descobrir servidores."""

    return _DESCOBERTA.pack(MSG_DESCOBERTA, sessao.bytes)


def pack_descoberta_ack(sessao):
    """Cria a mensagem binária de confirmação da descoberta."""

    return _DESCOBERTA.pack(MSG_DESCOBERTA_ACK, sessao.bytes)


def pack_requisicao(sessao, id_req, valor):
    """Codifica o ID e o valor em uma mensagem binária de requisição."""

    # Empacota o tipo, o ID e o valor no formato definido pelo protocolo.
    return _REQ.pack(MSG_REQUISICAO, sessao.bytes, id_req, valor)


def pack_ack(sessao, id_req, num_reqs, total_sum):
    """Codifica a confirmação e os totais atuais em uma mensagem binária."""

    # Empacota o tipo, o último ID processado, a quantidade e a soma total.
    return _ACK.pack(MSG_ACK, sessao.bytes, id_req, num_reqs, total_sum)


def pack_hb_fe():
    return _HB.pack(MSG_HB_FE)


def pack_descoberta_fe():
    return _DESCOBERTA_FE.pack(MSG_DESCOBERTA_FE)


def pack_descoberta_fe_ack(servidores):
    return struct.pack(f"!B{len(servidores)}I", MSG_DESCOBERTA_FE_ACK, *servidores)


def _unpack_com_sessao(formato, data):
    """Reconstrói o UUID completo, mantendo o mesmo tipo usado pelo cliente."""
    tipo, sessao, *campos = formato.unpack(data)
    return (tipo, UUID(bytes=sessao), *campos)


def unpack(data):
    """Decodifica uma mensagem válida ou retorna None se o formato for inválido."""

    # Rejeita mensagens vazias.
    if not data:
        return None

    # Lê o primeiro byte para identificar o tipo da mensagem.
    t = data[0]

    # Verifica o tipo e o tamanho antes de decodificar uma requisição.
    if t == MSG_REQUISICAO and len(data) == _REQ.size:
        msg = _unpack_com_sessao(_REQ, data)
        log(f"MSG_REQUISICAO: {msg}")
        return msg

    # Verifica o tipo e o tamanho antes de decodificar um ACK.
    if t == MSG_ACK and len(data) == _ACK.size:
        msg = _unpack_com_sessao(_ACK, data)
        log(f"MSG_ACK: {msg}")
        return msg

    # A descoberta e sua confirmação devem conter a sessão completa.
    if t in (MSG_DESCOBERTA, MSG_DESCOBERTA_ACK) and len(data) == _DESCOBERTA.size:
        log("MSG_DESCOBERTA" if t == MSG_DESCOBERTA else "MSG_DESCOBERTA_ACK")
        return _unpack_com_sessao(_DESCOBERTA, data)

    if t == MSG_HB_FE:
        log("Unpack heartbeat")
        return _HB.unpack(data)

    if t == MSG_DESCOBERTA_FE:
        log("Unpack descoberta FE")
        return _DESCOBERTA_FE.unpack(data)

    if t == MSG_DESCOBERTA_FE_ACK:
        log("Unpack descoberta FE ACK")
        (rx_type,) = struct.unpack_from("!B", data, 0)
        count = (len(data) - 1) // 4
        rx_items = list(struct.unpack_from(f"!{count}I", data, 1))
        return (rx_type, rx_items)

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

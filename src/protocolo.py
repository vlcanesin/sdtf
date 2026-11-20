"""
protocolo.py - Formato das mensagens da aplicação sobre UDP (compartilhado
entre cliente e servidor).

Mensagens (binárias, big-endian):

  DESCOBERTA        : [tipo=1][sessao:uuid16]                         (broadcast)
  DESCOBERTA_ACK    : [tipo=2][sessao:uuid16]                         (unicast)
  REQUISICAO        : [tipo=3][sessao:uuid16][id_req:u64][valor:u64]
  ACK               : [tipo=4][sessao:uuid16][id_req:u64][num_reqs:u64][total_sum:u64]
  HB_FE             : [tipo=5]
  DESCOBERTA_FE     : [tipo=6]                                        (multicast, RM -> FE)
  DESCOBERTA_FE_ACK : [tipo=7][epoca:u64][visao:u64][frontend:u32][replicas:u32 * n]
                      (unicast na descoberta e multicast na propagação da topologia)
  ESTADO            : [tipo=8][epoca:u64][visao:u64][seq:u64][total_sum:u64][m:u32]
                      m * [ip:4s][porta:u16][sessao:16s][id_req:u64][valor:u64]
                          [num_reqs:u64][total_sum:u64]                (unicast, FE -> RM)
  PARES             : [tipo=9][n:u32][ids:u32 * n]                    (unicast, RM -> RM, sem FE)

A sessão é um objeto UUID no código e ocupa 16 bytes no pacote (UUID.bytes).

No ACK, id_req é o ÚLTIMO id processado para aquele cliente (que coincide com
o id da requisição quando ela acabou de ser processada ou é duplicata).

O ESTADO é um único datagrama UDP; a fragmentação é delegada ao IP.
"""

import os
import random
import socket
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

        "MSG_HB_FE",

        "MSG_DESCOBERTA_FE",
        "MSG_DESCOBERTA_FE_ACK",
        "MSG_ESTADO",
        "MSG_PARES"
    ], start=1)
)

# Traduz o enum em constantes para o linter não reclamar:
(
    MSG_DESCOBERTA,
    MSG_DESCOBERTA_ACK,
    MSG_REQUISICAO,
    MSG_ACK,

    MSG_HB_FE,

    MSG_DESCOBERTA_FE,
    MSG_DESCOBERTA_FE_ACK,
    MSG_ESTADO,
    MSG_PARES
) = Mensagem

# Máscara para limitar valores ao intervalo de um inteiro sem sinal de 64 bits.
MASK64 = (1 << 64) - 1

# Máximo de payload de um datagrama UDP/IPv4: 65535 - 20 (IP) - 8 (UDP).
MAX_DATAGRAMA = 65507

# Define os formatos binários.
# ! = big-endian; B = 1 byte; 16s = UUID; Q = u64; I = u32; H = u16.
_DESCOBERTA = struct.Struct('!B16s')
_REQ = struct.Struct('!B16sQQ')
_ACK = struct.Struct('!B16sQQQ')
_HB = struct.Struct('!B')
_DESCOBERTA_FE = struct.Struct('!B')
_TOPOLOGIA = struct.Struct('!BQQI')
_ESTADO_CAB = struct.Struct('!BQQQQI')
_CLIENTE = struct.Struct('!4sH16sQQQQ')
_PARES_CAB = struct.Struct('!BI')   # tipo, n


def pack_descoberta(sessao):
    """Cria a mensagem binária usada para descobrir servidores."""

    return _DESCOBERTA.pack(MSG_DESCOBERTA, sessao.bytes)


def pack_descoberta_ack(sessao):
    """Cria a mensagem binária de confirmação da descoberta."""

    return _DESCOBERTA.pack(MSG_DESCOBERTA_ACK, sessao.bytes)


def pack_requisicao(sessao, id_req, valor):
    """Codifica o ID e o valor em uma mensagem binária de requisição."""

    return _REQ.pack(MSG_REQUISICAO, sessao.bytes, id_req, valor)


def pack_ack(sessao, id_req, num_reqs, total_sum):
    """Codifica a confirmação e os totais atuais em uma mensagem binária."""

    return _ACK.pack(MSG_ACK, sessao.bytes, id_req, num_reqs, total_sum)


def pack_hb_fe():
    return _HB.pack(MSG_HB_FE)


def pack_descoberta_fe():
    """Pedido de descoberta enviado pelo RM ao grupo multicast."""

    return _DESCOBERTA_FE.pack(MSG_DESCOBERTA_FE)


def pack_descoberta_fe_ack(visao):
    """Serializa só a visão (VisaoCluster). Usado na resposta à descoberta e
    na propagação da topologia."""

    replicas = sorted(visao.replicas)
    return (_TOPOLOGIA.pack(MSG_DESCOBERTA_FE_ACK, visao.epoca, visao.visao,
                            visao.frontend)
            + struct.pack(f"!{len(replicas)}I", *replicas))


def pack_estado(visao, estado):
    """Serializa a tabela completa (EstadoRecuperado) em um único datagrama.

    Levanta OSError se não couber; o Frontend trata como erro de envio.
    """

    corpo = b''.join(
        _CLIENTE.pack(socket.inet_aton(ip), porta, sessao.bytes,
                      r.id_req, r.valor, r.num_reqs, r.total_sum)
        for (ip, porta, sessao), r in estado.clientes.items())
    data = _ESTADO_CAB.pack(MSG_ESTADO, visao.epoca, visao.visao, estado.seq,
                            estado.total_sum, len(estado.clientes)) + corpo
    if len(data) > MAX_DATAGRAMA:
        raise OSError(f"Estado de {len(data)} bytes excede um datagrama UDP")
    return data


def pack_pares(ids):
    """Serializa um conjunto de IDs de servidores (IPv4 como u32).

    Levanta OSError se não couber em um datagrama.
    """

    ids = sorted(ids)
    data = _PARES_CAB.pack(MSG_PARES, len(ids)) + struct.pack(f"!{len(ids)}I", *ids)
    if len(data) > MAX_DATAGRAMA:
        raise OSError(f"Lista de {len(ids)} pares excede um datagrama UDP")
    return data


def _unpack_com_sessao(formato, data):
    """Reconstrói o UUID completo, mantendo o mesmo tipo usado pelo cliente."""
    tipo, sessao, *campos = formato.unpack(data)
    return (tipo, UUID(bytes=sessao), *campos)


def _unpack_topologia(data):
    if (len(data) < _TOPOLOGIA.size
            or (len(data) - _TOPOLOGIA.size) % 4 != 0):
        return None
    _, epoca, visao, frontend = _TOPOLOGIA.unpack_from(data)
    n = (len(data) - _TOPOLOGIA.size) // 4
    replicas = struct.unpack_from(f"!{n}I", data, _TOPOLOGIA.size)
    return (MSG_DESCOBERTA_FE_ACK, epoca, visao, frontend, frozenset(replicas))


def _unpack_estado(data):
    if len(data) < _ESTADO_CAB.size:
        return None
    _, epoca, visao, seq, soma, m = _ESTADO_CAB.unpack_from(data)
    if len(data) != _ESTADO_CAB.size + m * _CLIENTE.size:
        return None
    clientes, off = {}, _ESTADO_CAB.size
    for _ in range(m):
        ip, porta, sessao, *r = _CLIENTE.unpack_from(data, off)
        off += _CLIENTE.size
        clientes[(socket.inet_ntoa(ip), porta, UUID(bytes=sessao))] = tuple(r)
    return (MSG_ESTADO, epoca, visao, seq, soma, clientes)


def _unpack_pares(data):
    if len(data) < _PARES_CAB.size:
        return None
    _, n = _PARES_CAB.unpack_from(data)
    if len(data) != _PARES_CAB.size + 4 * n:
        return None
    ids = struct.unpack_from(f"!{n}I", data, _PARES_CAB.size)
    return (MSG_PARES, frozenset(ids))


def unpack(data):
    """Decodifica uma mensagem válida ou retorna None se o formato for inválido."""

    if not data:
        return None

    t = data[0]

    if t == MSG_REQUISICAO and len(data) == _REQ.size:
        msg = _unpack_com_sessao(_REQ, data)
        log(f"MSG_REQUISICAO: {msg}")
        return msg

    if t == MSG_ACK and len(data) == _ACK.size:
        msg = _unpack_com_sessao(_ACK, data)
        log(f"MSG_ACK: {msg}")
        return msg

    if t in (MSG_DESCOBERTA, MSG_DESCOBERTA_ACK) and len(data) == _DESCOBERTA.size:
        log("MSG_DESCOBERTA" if t == MSG_DESCOBERTA else "MSG_DESCOBERTA_ACK")
        return _unpack_com_sessao(_DESCOBERTA, data)

    if t == MSG_HB_FE:
        log("Unpack heartbeat")
        return None

    if t == MSG_DESCOBERTA_FE and len(data) == _DESCOBERTA_FE.size:
        log("Unpack descoberta FE")
        return _DESCOBERTA_FE.unpack(data)

    if t == MSG_DESCOBERTA_FE_ACK:
        log("Unpack descoberta FE ACK")
        return _unpack_topologia(data)

    if t == MSG_ESTADO:
        log("Unpack estado")
        return _unpack_estado(data)

    if t == MSG_PARES:
        log("Unpack pares")
        return _unpack_pares(data)

    # Rejeita mensagens com tipo desconhecido ou tamanho incorreto.
    log("Mensagem inválida")
    return None


def make_sender(sock):
    """
    Retorna uma função de envio de pacotes UDP.
    Permite simular perdas de pacotes por meio da variável de ambiente SD_LOSS.
    """

    try:
        p = float(os.environ.get('SD_LOSS', '0') or 0)
    except ValueError:
        p = 0.0

    if p <= 0:
        log(f"SD_LOSS <= 0, retornando sendto original")
        return sock.sendto

    rnd = random.random

    def lossy(data, addr):
        """Simula a perda de pacotes antes de enviá-los pelo socket."""

        if rnd() < p:
            return len(data)

        return sock.sendto(data, addr)

    log(f"SD_LOSS={p}, retornando função lossy")
    return lossy

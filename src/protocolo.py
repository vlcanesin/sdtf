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

MSG_DESCOBERTA = 1
MSG_DESCOBERTA_ACK = 2
MSG_REQUISICAO = 3
MSG_ACK = 4

MASK64 = (1 << 64) - 1          # soma em unsigned int de 64 bits (com wrap)

_REQ = struct.Struct('!BQQ')
_ACK = struct.Struct('!BQQQ')


def pack_descoberta():
    return bytes([MSG_DESCOBERTA])


def pack_descoberta_ack():
    return bytes([MSG_DESCOBERTA_ACK])


def pack_requisicao(id_req, valor):
    return _REQ.pack(MSG_REQUISICAO, id_req, valor)


def pack_ack(id_req, num_reqs, total_sum):
    return _ACK.pack(MSG_ACK, id_req, num_reqs, total_sum)


def unpack(data):
    """Devolve uma tupla cujo 1º item é o tipo, ou None se a mensagem for inválida."""
    if not data:
        return None
    t = data[0]
    if t == MSG_REQUISICAO and len(data) == _REQ.size:
        return _REQ.unpack(data)
    if t == MSG_ACK and len(data) == _ACK.size:
        return _ACK.unpack(data)
    if t in (MSG_DESCOBERTA, MSG_DESCOBERTA_ACK) and len(data) == 1:
        return (t,)
    return None


def make_sender(sock):
    """
    Devolve a função de envio (sendto). Se a variável de ambiente SD_LOSS
    (ex.: SD_LOSS=0.2) estiver definida, descarta essa fração dos pacotes
    enviados - útil apenas para TESTAR a robustez do protocolo contra perdas.
    Sem a variável, devolve sock.sendto diretamente (zero overhead).
    """
    try:
        p = float(os.environ.get('SD_LOSS', '0') or 0)
    except ValueError:
        p = 0.0
    if p <= 0:
        return sock.sendto
    rnd = random.random

    def lossy(data, addr):
        if rnd() < p:
            return len(data)
        return sock.sendto(data, addr)
    return lossy


"""
protocolo.py - Formato das mensagens da aplicação sobre UDP.

Duas camadas de comunicação, cada uma com seu decodificador:

Canal cliente <-> front-end: descoberta, requisições e confirmações.
Canal intra-cluster: eleição, replicação, sincronização e topologia.

As mensagens usam campos binários de tamanho fixo e ordem big-endian,
facilitando o empacotamento e a decodificação.
"""
import random
import socket
import struct
from uuid import UUID
from enum import IntEnum, global_enum

from src.config import ler_configuracao
from src.utils import log, logs_ativos


# Identificadores dos tipos de mensagem do protocolo.
# Novos tipos são adicionados sem alterar os valores existentes.
Mensagem = global_enum(
    IntEnum("Mensagem", [
        "MSG_DESCOBERTA",
        "MSG_DESCOBERTA_ACK",
        "MSG_REQUISICAO",
        "MSG_ACK",

        "MSG_HB_FE",

        "MSG_DESCOBERTA_ANEL",
        "MSG_DESCOBERTA_ANEL_ACK",

        "MSG_ANEL",
        "MSG_ANEL_ACK",

        # --- Parte 2 ---
        "MSG_NOVO_FE",
        "MSG_OPERACAO",
        "MSG_RESPOSTA",
        "MSG_NACK",
        "MSG_ESTADO",
        "MSG_SYNC_OK",
        "MSG_TOPOLOGIA",
    ], start=1)
)

# Disponibiliza os identificadores como constantes.
(
    MSG_DESCOBERTA,
    MSG_DESCOBERTA_ACK,
    MSG_REQUISICAO,
    MSG_ACK,

    MSG_HB_FE,

    MSG_DESCOBERTA_ANEL,
    MSG_DESCOBERTA_ANEL_ACK,

    MSG_ANEL,
    MSG_ANEL_ACK,

    MSG_NOVO_FE,
    MSG_OPERACAO,
    MSG_RESPOSTA,
    MSG_NACK,
    MSG_ESTADO,
    MSG_SYNC_OK,
    MSG_TOPOLOGIA,
) = Mensagem

# Limita valores ao intervalo de um inteiro sem sinal de 64 bits.
MASK64 = (1 << 64) - 1

# Fases do algoritmo de eleição em anel.
ANEL_ELEICAO = 1
ANEL_COORDENADOR = 2

# Limites dos datagramas e das listas de servidores.
MAX_DATAGRAMA_CLUSTER = 1400
MAX_ANEL_IDS = 255

# Formatos binários do canal cliente.
# ! indica big-endian; B = 1 byte; Q = 8 bytes; 16s = UUID.
_DESCOBERTA = struct.Struct('!B16s')
_REQ = struct.Struct('!B16sQQ')
_ACK = struct.Struct('!B16sQQQ')
_HB = struct.Struct('!B')
_HB_ACK = struct.Struct('!BB')

# Formato do aviso de troca de front-end.
_NOVO_FE = struct.Struct('!BQ')

# Formatos binários do canal intra-cluster.
_DESC_ANEL = struct.Struct('!BI')
_DESC_ANEL_ACK = struct.Struct('!BIIQQ')
_ANEL_CAB = struct.Struct('!BBQIIB')
_ANEL_ACK = struct.Struct('!BBQII')
_OPERACAO = struct.Struct('!BQQQ4sH16sQQ')
_RESPOSTA = struct.Struct('!BQQQIQQ')
_NACK = struct.Struct('!BIQQQ')
_ESTADO_CAB = struct.Struct('!BIQQQQHHH')
_ESTADO_ENT = struct.Struct('!4sH16sQQQQ')
_SYNC_OK = struct.Struct('!BIQQQ')
_TOPO_CAB = struct.Struct('!BQQIH')
_TOPO_ENT = struct.Struct('!IB')

# Calcula quantas entradas cabem em cada fragmento.
MAX_CLIENTES_FRAGMENTO = (MAX_DATAGRAMA_CLUSTER - _ESTADO_CAB.size) // _ESTADO_ENT.size
MAX_SERVIDORES_TOPOLOGIA = (MAX_DATAGRAMA_CLUSTER - _TOPO_CAB.size) // _TOPO_ENT.size


# ----------------------------------------------------------------------------
# Canal cliente <-> front-end
# ----------------------------------------------------------------------------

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


def pack_novo_fe(epoca):
    """Aviso do novo front-end aos clientes; eles devem refazer a descoberta."""

    return _NOVO_FE.pack(MSG_NOVO_FE, epoca)


def eh_novo_fe(data, addr=None):
    """True se ``data`` é um aviso NOVO_FE válido.

    A assinatura ``(data, addr)`` é a esperada por ``aviso_novo_frontend`` de
    ``ProcessamentoCliente``; o aviso só pede redescoberta, quem confirma o
    novo FE é a resposta da descoberta.
    """

    return len(data) == _NOVO_FE.size and data[0] == MSG_NOVO_FE


def _unpack_com_sessao(formato, data):
    """Reconstrói o UUID completo, mantendo o mesmo tipo usado pelo cliente."""
    tipo, sessao, *campos = formato.unpack(data)
    return (tipo, UUID(bytes=sessao), *campos)


def unpack(data):
    """Decodifica uma mensagem do canal cliente ou retorna None se for inválida.

    Mensagens do cluster não são aceitas aqui (canais desacoplados): use
    ``unpack_cluster`` no socket intra-cluster.
    """

    # Ignora datagramas vazios.
    if not data:
        return None

    # Identifica o tipo da mensagem pelo primeiro byte.
    t = data[0]

    # Decodifica requisições com tamanho válido.
    if t == MSG_REQUISICAO and len(data) == _REQ.size:
        msg = _unpack_com_sessao(_REQ, data)
        if logs_ativos():
            log(f"MSG_REQUISICAO: {msg}")
        return msg

    # Decodifica confirmações com tamanho válido.
    if t == MSG_ACK and len(data) == _ACK.size:
        msg = _unpack_com_sessao(_ACK, data)
        if logs_ativos():
            log(f"MSG_ACK: {msg}")
        return msg

    # Decodifica descoberta e confirmação de descoberta.
    if t in (MSG_DESCOBERTA, MSG_DESCOBERTA_ACK) and len(data) == _DESCOBERTA.size:
        if logs_ativos():
            log("MSG_DESCOBERTA" if t == MSG_DESCOBERTA else "MSG_DESCOBERTA_ACK")
        return _unpack_com_sessao(_DESCOBERTA, data)

    # Decodifica o aviso de troca de front-end.
    if t == MSG_NOVO_FE and len(data) == _NOVO_FE.size:
        if logs_ativos():
            log("MSG_NOVO_FE")
        return _NOVO_FE.unpack(data)

    # Heartbeat é tratado exclusivamente no canal do cluster.
    if t == MSG_HB_FE:
        if logs_ativos():
            log("Unpack heartbeat")
        return None

    # Rejeita mensagens desconhecidas ou com tamanho incorreto.
    log("Mensagem inválida")
    return None


# ----------------------------------------------------------------------------
# Canal do cluster - empacotamento
# ----------------------------------------------------------------------------

def pack_hb_fe(token=b''):
    """Heartbeat do FE. ``token`` (opcional) é anexado ao final; o Heartbeat
    usa-o para ignorar o próprio multicast. Sem argumentos, o resultado é o
    mesmo da Parte 1 (1 byte)."""

    return _HB.pack(MSG_HB_FE) + token


def pack_descoberta_anel(id_servidor):
    """Um servidor anuncia seu ID e pede que os demais se identifiquem."""

    return _DESC_ANEL.pack(MSG_DESCOBERTA_ANEL, id_servidor)


def pack_descoberta_anel_ack(id_servidor, frontend=0, epoca=0, visao=0):
    """Resposta (unicast) com o ID próprio e o FE/época/visão que o nó conhece.
    ``frontend=0`` significa 'nenhum FE conhecido' (0.0.0.0 não é um servidor)."""

    return _DESC_ANEL_ACK.pack(MSG_DESCOBERTA_ANEL_ACK, id_servidor, frontend, epoca, visao)


def pack_anel(fase, epoca, iniciador, lider, ids):
    """Mensagem do algoritmo do anel.

    ``ANEL_ELEICAO``: ``ids`` acumula os nós ativos; ``lider`` é ignorado (0).
    ``ANEL_COORDENADOR``: ``lider`` é o eleito e ``ids`` os membros ativos.
    A mensagem termina ao voltar ao ``iniciador``.
    """

    ids = tuple(ids)
    if fase not in (ANEL_ELEICAO, ANEL_COORDENADOR):
        raise ValueError(f'Fase de eleição desconhecida: {fase}')
    if len(ids) > MAX_ANEL_IDS:
        raise ValueError(f'Anel com mais de {MAX_ANEL_IDS} servidores')
    return (_ANEL_CAB.pack(MSG_ANEL, fase, epoca, iniciador, lider, len(ids))
            + struct.pack(f'!{len(ids)}I', *ids))


def pack_anel_eleicao(epoca, iniciador, ids):
    return pack_anel(ANEL_ELEICAO, epoca, iniciador, 0, ids)


def pack_anel_coordenador(epoca, iniciador, lider, ids):
    return pack_anel(ANEL_COORDENADOR, epoca, iniciador, lider, ids)


def pack_anel_ack(fase, epoca, iniciador, remetente):
    """Confirma o recebimento de uma mensagem do anel; sem ele o remetente
    tenta de novo e, esgotadas as tentativas, pula o sucessor."""

    return _ANEL_ACK.pack(MSG_ANEL_ACK, fase, epoca, iniciador, remetente)


def pack_operacao(epoca, visao, seq, cliente, sessao, id_req, valor):
    """Operação sequenciada que o FE dissemina às réplicas.
    ``cliente`` é ``(ip_str, porta)``."""

    return _OPERACAO.pack(MSG_OPERACAO, epoca, visao, seq, socket.inet_aton(cliente[0]),
                          cliente[1], sessao.bytes, id_req, valor)


def pack_resposta(epoca, visao, seq, replica, num_reqs, total_sum):
    """Voto de uma réplica: resultado após aplicar a operação ``seq``."""

    return _RESPOSTA.pack(MSG_RESPOSTA, epoca, visao, seq, replica, num_reqs, total_sum)


def pack_nack(replica, seq, epoca, visao):
    """Réplica pede ao FE o prefixo confirmado (``seq``: último aplicado)."""

    return _NACK.pack(MSG_NACK, replica, seq, epoca, visao)


def pack_sync_ok(replica, epoca, visao, seq):
    """Réplica confirma que instalou o estado até ``seq`` (libera o voto)."""

    return _SYNC_OK.pack(MSG_SYNC_OK, replica, epoca, visao, seq)


def pack_estado(replica, epoca, visao, seq, total_sum, clientes):
    """Snapshot do FE para uma réplica; devolve a LISTA de datagramas.

    ``clientes``: iterável de ``(ip, porta, sessao, id_req, valor, num_reqs,
    total_sum)`` (a tabela de deduplicação). Como ela pode não caber em um
    datagrama, é dividida em fragmentos de até ``MAX_CLIENTES_FRAGMENTO``
    entradas; use ``ReagrupadorEstado`` no receptor.
    """

    # Codifica cada cliente antes de dividir o estado em fragmentos.
    entradas = [_ESTADO_ENT.pack(socket.inet_aton(ip), porta, sessao.bytes,
                                 id_req, valor, num_reqs, soma)
                for ip, porta, sessao, id_req, valor, num_reqs, soma in clientes]
    blocos = [entradas[i:i + MAX_CLIENTES_FRAGMENTO]
              for i in range(0, len(entradas), MAX_CLIENTES_FRAGMENTO)] or [[]]
    if len(blocos) > 0xffff:
        raise ValueError('Estado grande demais para fragmentar')
    return [_ESTADO_CAB.pack(MSG_ESTADO, replica, epoca, visao, seq, total_sum,
                             i, len(blocos), len(bloco)) + b''.join(bloco)
            for i, bloco in enumerate(blocos)]


def pack_topologia(epoca, visao, frontend, servidores):
    """Tabela de servidores propagada pelo FE. ``servidores``: mapeamento (ou
    iterável de pares) ``id -> ativo``, incluindo os inativos."""

    pares = list(servidores.items() if hasattr(servidores, 'items') else servidores)
    if len(pares) > MAX_SERVIDORES_TOPOLOGIA:
        raise ValueError(f'Mais de {MAX_SERVIDORES_TOPOLOGIA} servidores')
    return (_TOPO_CAB.pack(MSG_TOPOLOGIA, epoca, visao, frontend, len(pares))
            + b''.join(_TOPO_ENT.pack(s, 1 if ativo else 0) for s, ativo in pares))


# ----------------------------------------------------------------------------
# Canal do cluster - decodificação
# ----------------------------------------------------------------------------

# Cada decodificador valida o tamanho e o conteúdo da mensagem.
# O primeiro elemento da tupla retornada é sempre o tipo.
def _un_hb(data):
    return (MSG_HB_FE, bytes(data[1:]))


def _un_desc_anel(data):
    return _DESC_ANEL.unpack(data) if len(data) == _DESC_ANEL.size else None


def _un_desc_anel_ack(data):
    return _DESC_ANEL_ACK.unpack(data) if len(data) == _DESC_ANEL_ACK.size else None


def _un_anel(data):
    if len(data) < _ANEL_CAB.size:
        return None
    tipo, fase, epoca, iniciador, lider, n = _ANEL_CAB.unpack_from(data)

    # Confere a fase e a quantidade de IDs recebidos.
    if fase not in (ANEL_ELEICAO, ANEL_COORDENADOR) or len(data) != _ANEL_CAB.size + 4 * n:
        return None
    ids = struct.unpack_from(f'!{n}I', data, _ANEL_CAB.size)
    return (tipo, fase, epoca, iniciador, lider, ids)


def _un_anel_ack(data):
    if len(data) != _ANEL_ACK.size:
        return None
    msg = _ANEL_ACK.unpack(data)
    return msg if msg[1] in (ANEL_ELEICAO, ANEL_COORDENADOR) else None


def _un_operacao(data):
    if len(data) != _OPERACAO.size:
        return None
    tipo, epoca, visao, seq, ip, porta, sessao, id_req, valor = _OPERACAO.unpack(data)

    # Reconstrói os campos de endereço e sessão.
    return (tipo, epoca, visao, seq, (socket.inet_ntoa(ip), porta), UUID(bytes=sessao),
            id_req, valor)


def _un_resposta(data):
    return _RESPOSTA.unpack(data) if len(data) == _RESPOSTA.size else None


def _un_nack(data):
    return _NACK.unpack(data) if len(data) == _NACK.size else None


def _un_sync_ok(data):
    return _SYNC_OK.unpack(data) if len(data) == _SYNC_OK.size else None


def _un_estado(data):
    if len(data) < _ESTADO_CAB.size:
        return None
    tipo, replica, epoca, visao, seq, soma, idx, total, n = _ESTADO_CAB.unpack_from(data)

    # Valida o fragmento antes de reconstruir suas entradas.
    if total < 1 or idx >= total or len(data) != _ESTADO_CAB.size + n * _ESTADO_ENT.size:
        return None
    entradas = []
    for ip, porta, sessao, id_req, valor, num_reqs, total_sum in _ESTADO_ENT.iter_unpack(
            data[_ESTADO_CAB.size:]):
        entradas.append((socket.inet_ntoa(ip), porta, UUID(bytes=sessao),
                         id_req, valor, num_reqs, total_sum))
    return (tipo, replica, epoca, visao, seq, soma, idx, total, tuple(entradas))


def _un_topologia(data):
    if len(data) < _TOPO_CAB.size:
        return None
    tipo, epoca, visao, frontend, n = _TOPO_CAB.unpack_from(data)

    # Verifica o tamanho e os indicadores de atividade dos servidores.
    if len(data) != _TOPO_CAB.size + n * _TOPO_ENT.size:
        return None
    pares = []
    for s, ativo in _TOPO_ENT.iter_unpack(data[_TOPO_CAB.size:]):
        if ativo not in (0, 1):
            return None
        pares.append((s, bool(ativo)))
    return (tipo, epoca, visao, frontend, tuple(pares))


# Relaciona cada tipo de mensagem ao seu decodificador.
_DECODIFICADORES_CLUSTER = {
    MSG_HB_FE: _un_hb,
    MSG_DESCOBERTA_ANEL: _un_desc_anel,
    MSG_DESCOBERTA_ANEL_ACK: _un_desc_anel_ack,
    MSG_ANEL: _un_anel,
    MSG_ANEL_ACK: _un_anel_ack,
    MSG_OPERACAO: _un_operacao,
    MSG_RESPOSTA: _un_resposta,
    MSG_NACK: _un_nack,
    MSG_ESTADO: _un_estado,
    MSG_SYNC_OK: _un_sync_ok,
    MSG_TOPOLOGIA: _un_topologia,
}


def unpack_cluster(data):
    """Decodifica uma mensagem do canal do cluster; None se inválida.

    Formatos devolvidos (sempre ``(tipo, ...)``):
      HB_FE               (tipo, token)
      DESCOBERTA_ANEL     (tipo, id)
      DESCOBERTA_ANEL_ACK (tipo, id, frontend, epoca, visao)
      ANEL                (tipo, fase, epoca, iniciador, lider, ids)
      ANEL_ACK            (tipo, fase, epoca, iniciador, remetente)
      OPERACAO            (tipo, epoca, visao, seq, (ip, porta), sessao, id_req, valor)
      RESPOSTA            (tipo, epoca, visao, seq, replica, num_reqs, total_sum)
      NACK                (tipo, replica, seq, epoca, visao)
      ESTADO              (tipo, replica, epoca, visao, seq, total_sum, frag, frags,
                           ((ip, porta, sessao, id_req, valor, num_reqs, total_sum), ...))
      SYNC_OK             (tipo, replica, epoca, visao, seq)
      TOPOLOGIA           (tipo, epoca, visao, frontend, ((id, ativo), ...))
    """

    if not data:
        return None

    # Seleciona o decodificador pelo identificador da mensagem.
    decodificar = _DECODIFICADORES_CLUSTER.get(data[0])
    msg = decodificar(data) if decodificar is not None else None
    if msg is None:
        if logs_ativos():
            log(f"Mensagem de cluster inválida: tipo={data[0]}, tamanho={len(data)}")
        return None
    if logs_ativos():
        # Evita logs muito extensos para mensagens com vários fragmentos.
        log(f"Cluster {Mensagem(msg[0]).name}: {str(msg)[:200]}", prefix="TRACE")
    return msg


class ReagrupadorEstado:
    """Reúne os fragmentos de ESTADO (que podem chegar fora de ordem,
    duplicados ou incompletos, pois o UDP não é confiável).

    ``adicionar(msg)`` recebe o resultado de ``unpack_cluster`` e devolve
    ``None`` enquanto faltar fragmento; ao completar, devolve
    ``(replica, epoca, visao, seq, total_sum, clientes)``, com ``clientes`` na
    ordem original. Um snapshot incompleto é descartado quando chega outro mais
    novo (ou sai do limite ``max_pendentes``); o FE reenvia por NACK/preparação.
    """

    def __init__(self, max_pendentes=4):
        self.max_pendentes = max_pendentes
        self._parciais = {}

    def adicionar(self, msg):
        if not msg or msg[0] != MSG_ESTADO:
            return None
        _, replica, epoca, visao, seq, soma, idx, total, entradas = msg
        chave = (replica, epoca, visao, seq, soma)
        parcial = self._parciais.get(chave)
        if parcial is None:
            # Descarta snapshots antigos quando o limite de pendências é atingido.
            while len(self._parciais) >= self.max_pendentes:
                del self._parciais[min(self._parciais, key=lambda k: k[1:4])]
            parcial = self._parciais[chave] = {'total': total, 'frags': {}}
        if parcial['total'] != total:
            return None

        # Ignora fragmentos duplicados e aguarda os restantes.
        parcial['frags'].setdefault(idx, entradas)
        if len(parcial['frags']) < total:
            return None
        del self._parciais[chave]

        # Reúne as entradas na ordem original.
        clientes = tuple(e for i in range(total) for e in parcial['frags'][i])
        return (replica, epoca, visao, seq, soma, clientes)


def make_sender(sock):
    """
    Retorna uma função de envio de pacotes UDP.
    Permite simular perdas de pacotes por meio da variável SD_LOSS, lida do
    ambiente ou do .env (o ambiente tem precedência).
    """

    try:
        p = float(ler_configuracao().get('SD_LOSS', '0') or 0)
    except ValueError:
        # Usa zero se o valor configurado não for numérico.
        p = 0.0

    # Mantém o envio original quando a simulação está desativada.
    if p <= 0:
        log(f"SD_LOSS <= 0, retornando sendto original")
        return sock.sendto

    rnd = random.random

    def lossy(data, addr):
        """Simula a perda de pacotes antes de enviá-los pelo socket."""

        # Descarta o pacote conforme a probabilidade configurada.
        if rnd() < p:
            return len(data)

        return sock.sendto(data, addr)

    log(f"SD_LOSS={p}, retornando função lossy")
    return lossy

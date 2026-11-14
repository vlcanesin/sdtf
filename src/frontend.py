"""Sequenciador e quórum. O transporte e a recuperação pertencem ao nó.

Não abre sockets nem elege líderes. Os callbacks de transporte devem retornar
em tempo limitado; o dono do socket autentica a origem lógica de cada réplica.
"""

from collections import Counter
from dataclasses import dataclass, field
import ipaddress
import math
import threading
import time
from typing import Callable, Dict, FrozenSet, Mapping, Protocol, Tuple
from uuid import UUID

MASK64 = (1 << 64) - 1
Endereco = Tuple[str, int]
ChaveCliente = Tuple[str, int, UUID]


def maioria(quantidade):
    return quantidade // 2 + 1


def _inteiro(valor, minimo=0):
    return type(valor) is int and minimo <= valor <= MASK64


def _endereco(addr):
    try:
        return (isinstance(addr, tuple) and len(addr) == 2
                and str(ipaddress.IPv4Address(addr[0])) == addr[0]
                and type(addr[1]) is int and 1 <= addr[1] <= 65535)
    except (ValueError, TypeError):
        return False


@dataclass(frozen=True)
class VisaoCluster:
    epoca: int
    visao: int
    frontend: int
    replicas: FrozenSet[int]

    def __post_init__(self):
        object.__setattr__(self, 'replicas', frozenset(self.replicas))
        if (not all(_inteiro(x) for x in (self.epoca, self.visao, self.frontend))
                or any(not _inteiro(x) for x in self.replicas)
                or self.frontend in self.replicas):
            raise ValueError('Visão inválida ou frontend incluído nas réplicas')


@dataclass(frozen=True)
class Operacao:
    epoca: int
    visao: int
    seq: int
    cliente: Endereco
    sessao: UUID
    id_req: int
    valor: int

    @property
    def chave(self):
        return (*self.cliente, self.sessao)


@dataclass(frozen=True)
class RespostaReplica:
    epoca: int
    visao: int
    seq: int
    replica: int
    num_reqs: int
    total_sum: int


@dataclass(frozen=True)
class ResultadoCliente:
    id_req: int = 0
    valor: int = 0
    num_reqs: int = 0
    total_sum: int = 0


@dataclass(frozen=True)
class EstadoRecuperado:
    """Prefixo reconciliado pelo cluster, incluindo pedidos sem ACK ao cliente."""
    seq: int
    total_sum: int
    clientes: Mapping[ChaveCliente, ResultadoCliente]


@dataclass(frozen=True)
class ConfigFrontend:
    max_pendentes: int = 64
    retransmissao: float = 0.050
    quorum: Callable[[int], int] = maioria

    def __post_init__(self):
        if (type(self.max_pendentes) is not int or self.max_pendentes < 1
                or not math.isfinite(self.retransmissao) or self.retransmissao <= 0):
            raise ValueError('Limites do frontend devem ser positivos e finitos')


class TransporteFrontend(Protocol):
    def enviar_operacao(self, operacao: Operacao) -> None: ...
    def enviar_ack(self, cliente: Endereco, sessao: UUID,
                   resultado: ResultadoCliente) -> None: ...
    def enviar_descoberta(self, cliente: Endereco, sessao: UUID) -> None: ...
    def solicitar_recuperacao(self, replica: int, seq: int) -> None: ...


@dataclass
class _Pendente:
    operacao: Operacao
    respostas: Dict[int, Tuple[int, int]] = field(default_factory=dict)
    divergentes: set = field(default_factory=set)


class Frontend:
    def __init__(self, transporte: TransporteFrontend, interface,
                 config=None, relogio=time.monotonic):
        self.transporte = transporte
        self.ui = interface
        self.config = config or ConfigFrontend()
        self.relogio = relogio
        self._cond = threading.Condition()
        # Barreira de emissão: suspender aguarda envios já iniciados. Não é
        # o lock do estado, e a recepção de votos nunca precisa desta barreira.
        self._emissao = threading.RLock()
        self._ciclo = threading.Lock()
        self._ativo = False
        self._visao = None
        self._seq = self._confirmado = self._total = 0
        self._clientes = {}
        self._pendentes = {}
        self._por_cliente = {}
        self._threads = set()
        self.erros = []

    def _evento(self, nome, **dados):
        self.ui.evento(nome, **dados)

    def ativar(self, visao, estado_recuperado):
        """O coordenador garante que o prefixo não contém lacunas/conflitos."""
        e = estado_recuperado
        clientes = dict(e.clientes)
        if not _inteiro(e.seq) or not _inteiro(e.total_sum):
            raise ValueError('Estado recuperado inválido')
        if e.seq == 0 and e.total_sum != 0:
            raise ValueError('Estado inicial deve estar zerado')
        for chave, r in clientes.items():
            if (not isinstance(chave, tuple) or len(chave) != 3
                    or not _endereco(chave[:2]) or not isinstance(chave[2], UUID)
                    or not isinstance(r, ResultadoCliente)
                    or not all(_inteiro(x) for x in
                               (r.id_req, r.valor, r.num_reqs, r.total_sum))
                    or r.num_reqs > e.seq or r.id_req > r.num_reqs
                    or (r.id_req == 0 and r != ResultadoCliente())
                    or (r.id_req > 0 and r.valor == 0)):
                raise ValueError('Tabela de deduplicação inválida')
        # Cada operação pertence a uma sessão. O último resultado global e a
        # contagem por sessão devem estar presentes na recuperação completa.
        if (sum(r.id_req for r in clientes.values()) != e.seq
                or (e.seq and not any(r.num_reqs == e.seq and r.total_sum == e.total_sum
                                     for r in clientes.values()))):
            raise ValueError('Recuperação incompleta: falta deduplicação do prefixo')
        quorum = self.config.quorum(len(visao.replicas))
        if type(quorum) is not int or quorum < 1 or (visao.replicas and quorum > len(visao.replicas)):
            raise ValueError('Quórum inválido')
        with self._ciclo, self._emissao:
            with self._cond:
                if self._ativo or self._threads:
                    raise RuntimeError('Suspenda e aguarde os trabalhadores antes de ativar')
                if self._visao and ((visao.epoca, visao.visao) <=
                                    (self._visao.epoca, self._visao.visao)):
                    raise ValueError('A nova visão deve avançar a época/versão')
                if e.seq < self._confirmado:
                    raise ValueError('Recuperação perderia resultados confirmados')
                for chave, anterior in self._clientes.items():
                    novo = clientes.get(chave, ResultadoCliente())
                    if (novo.id_req < anterior.id_req or
                            (novo.id_req == anterior.id_req and novo != anterior)):
                        raise ValueError('Recuperação perdeu ou alterou resultado confirmado')
                self._visao, self._quorum = visao, quorum
                self._seq = self._confirmado = e.seq
                self._total = e.total_sum
                self._clientes = clientes
                self._pendentes.clear()
                self._por_cliente.clear()
                self._ativo = True
            self._evento('ativado', epoca=visao.epoca, visao=visao.visao,
                         replicas=len(visao.replicas), quorum=quorum)

    def suspender(self):
        with self._ciclo:
            with self._emissao:
                with self._cond:
                    self._ativo = False
                    trabalhadores = tuple(self._threads)
                    self._cond.notify_all()
            for thread in trabalhadores:
                thread.join()
            self._evento('suspenso')

    def estado(self):
        """Fotografia confirmada local; não substitui reconciliação do cluster."""
        with self._cond:
            return EstadoRecuperado(self._confirmado, self._total, dict(self._clientes))

    def receber_descoberta(self, cliente, sessao):
        if not _endereco(cliente) or not isinstance(sessao, UUID):
            return False
        with self._emissao:
            with self._cond:
                if not self._ativo or not self._visao.replicas:
                    return False
                self._clientes.setdefault((*cliente, sessao), ResultadoCliente())
            try:
                self.transporte.enviar_descoberta(cliente, sessao)
            except OSError as exc:
                self._evento('erro_envio', erro=str(exc))
                return False
        return True

    def receber_requisicao(self, cliente, sessao, id_req, valor):
        if (not _endereco(cliente) or not isinstance(sessao, UUID)
                or not _inteiro(id_req, 1) or not _inteiro(valor, 1)):
            return 'invalida'
        chave = (*cliente, sessao)
        with self._emissao:
            with self._cond:
                if not self._ativo or not self._visao.replicas:
                    return 'inativo'
                anterior = self._clientes.get(chave, ResultadoCliente())
                if id_req <= anterior.id_req:
                    if id_req == anterior.id_req and valor != anterior.valor:
                        return 'conflito'
                    resultado, status = anterior, 'concluida'
                elif id_req != anterior.id_req + 1:
                    resultado, status = anterior, 'fora_de_ordem'
                elif chave in self._por_cliente:
                    p = self._pendentes[self._por_cliente[chave]]
                    return 'pendente' if p.operacao.valor == valor else 'conflito'
                else:
                    if len(self._threads) >= self.config.max_pendentes:
                        return 'ocupado'
                    if self._seq == MASK64:
                        return 'sequencia_esgotada'
                    self._seq += 1
                    v = self._visao
                    op = Operacao(v.epoca, v.visao, self._seq, cliente, sessao, id_req, valor)
                    p = _Pendente(op)
                    self._pendentes[op.seq] = p
                    self._por_cliente[chave] = op.seq
                    thread = threading.Thread(target=self._executar, args=(p,),
                                              name=f'fe-req-{op.seq}')
                    self._threads.add(thread)
                    try:
                        thread.start()
                    except RuntimeError:
                        self._threads.remove(thread)
                        del self._pendentes[op.seq]
                        del self._por_cliente[chave]
                        self._seq -= 1
                        raise
                    return 'nova'
            self._enviar_ack(cliente, sessao, resultado)
            return status

    def _enviar_ack(self, cliente, sessao, resultado):
        try:
            self.transporte.enviar_ack(cliente, sessao, resultado)
        except OSError as exc:
            self._evento('erro_envio', id_req=resultado.id_req, erro=str(exc))

    def receber_resposta(self, resposta):
        r = resposta
        if not all(_inteiro(x) for x in (r.epoca, r.visao, r.seq, r.replica,
                                        r.num_reqs, r.total_sum)):
            return False
        with self._cond:
            if not self._ativo:
                return False
            v = self._visao
            p = self._pendentes.get(r.seq)
            if (p is None or (r.epoca, r.visao) != (v.epoca, v.visao)
                    or r.replica not in v.replicas or r.num_reqs != r.seq
                    or r.replica in p.divergentes):
                return False
            voto = (r.num_reqs, r.total_sum)
            anterior = p.respostas.get(r.replica)
            if anterior is not None and anterior != voto:
                p.divergentes.add(r.replica)
                del p.respostas[r.replica]
            else:
                p.respostas[r.replica] = voto
            self._cond.notify_all()
            return True

    def _resultado(self, p):
        votos = Counter(p.respostas.values())
        vencedores = [r for r, n in votos.items() if n >= self._quorum]
        return vencedores[0] if len(vencedores) == 1 else None

    def solicitar_recuperacao(self, replica, seq):
        """Lacunas fora das pendências exigem MSG_UPDATE e metadados de sessão."""
        with self._emissao:
            with self._cond:
                if (not self._ativo or replica not in self._visao.replicas
                        or not _inteiro(seq) or seq > self._confirmado):
                    return False
            self.transporte.solicitar_recuperacao(replica, seq)
            return True

    def informar_membro(self, evento, replica):
        if evento not in ('falha', 'ingresso', 'retorno'):
            raise ValueError('Evento de membro desconhecido')
        self._evento(evento, replica=replica)

    def _executar(self, p):
        op = p.operacao
        prazo = self.relogio()
        try:
            self._evento('recebida', seq=op.seq, cliente=op.cliente, id_req=op.id_req)
            while True:
                with self._cond:
                    if not self._ativo:
                        return
                    pronto = self._resultado(p) is not None and op.seq == self._confirmado + 1
                    restante = prazo - self.relogio()
                    if not pronto and restante > 0:
                        self._cond.wait(restante)
                        continue
                with self._emissao:
                    with self._cond:
                        if not self._ativo:
                            return
                        voto = self._resultado(p)
                        confirmar = voto is not None and op.seq == self._confirmado + 1
                        if confirmar:
                            resultado = ResultadoCliente(op.id_req, op.valor, *voto)
                            self._clientes[op.chave] = resultado
                            self._confirmado, self._total = voto
                            del self._pendentes[op.seq]
                            del self._por_cliente[op.chave]
                            self._cond.notify_all()
                    if confirmar:
                        # Guardar antes do envio permite repetir o ACK se ele se perder.
                        self._enviar_ack(op.cliente, op.sessao, resultado)
                        self.ui.requisicao(time.time(), op.cliente[0], 0, op.id_req,
                                           op.valor, resultado.num_reqs, resultado.total_sum)
                        return
                    try:
                        self.transporte.enviar_operacao(op)
                    except OSError as exc:
                        self._evento('erro_envio', seq=op.seq, erro=str(exc))
                    prazo = self.relogio() + self.config.retransmissao
        except Exception as exc:
            # Uma falha de programação/adaptador não pode deixar um buraco de
            # sequência enquanto o FE segue aceitando novas operações.
            with self._cond:
                self.erros.append(exc)
                self._ativo = False
                self._cond.notify_all()
            try:
                self._evento('erro_fatal', seq=op.seq, erro=str(exc))
            except Exception:
                pass  # O erro original permanece disponível em erros.
        finally:
            with self._cond:
                self._threads.discard(threading.current_thread())
                self._cond.notify_all()

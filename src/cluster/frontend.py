"""Sequenciador e quórum. O transporte e a recuperação pertencem ao nó.

Não abre sockets nem elege líderes. Os callbacks de transporte devem retornar
em tempo limitado; o dono do socket autentica a origem lógica de cada réplica.
"""

from collections import Counter
from dataclasses import dataclass, field, replace
import ipaddress
import math
import threading
import time
from typing import Callable, Dict, Protocol, Tuple
from uuid import UUID
from types import MappingProxyType
from collections.abc import Mapping

from src.cluster.estado import EstadoServidor, EstadoRecuperado, ResultadoCliente
from src.config import ler_configuracao
from src.utils import log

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
    servidores: Mapping[int, bool]

    def __post_init__(self):
        # Os chamadores antigos podem fornecer apenas o conjunto de RMs ativos.
        if isinstance(self.servidores, Mapping):
            tabela = dict(self.servidores)
        else:
            if self.frontend in self.servidores:
                raise ValueError('Frontend incluído nas réplicas')
            tabela = {s: True for s in self.servidores}
            tabela[self.frontend] = True
        if (not all(_inteiro(x) for x in (self.epoca, self.visao, self.frontend))
                or self.frontend > 0xffffffff
                or any(not _inteiro(s) or s > 0xffffffff or type(a) is not bool
                       for s, a in tabela.items()) or tabela.get(self.frontend) is not True):
            raise ValueError('Visão inválida')
        object.__setattr__(self, 'servidores', MappingProxyType(tabela))

    @property
    def replicas(self):
        """RMs ativos derivados da única tabela; não armazena uma segunda lista."""
        return frozenset(s for s, ativo in self.servidores.items()
                         if ativo and s != self.frontend)

    def com_ativos(self, membros, **alteracoes):
        """Preserva IDs conhecidos como inativos ao mudar os participantes."""
        fe = alteracoes.get('frontend', self.frontend)
        ativos = set(membros) | {fe}
        tabela = {s: s in ativos for s in self.servidores.keys() | ativos}
        return replace(self, servidores=tabela, **alteracoes)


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
class ConfigFrontend:
    max_pendentes: int = 64
    retransmissao: float = 0.050
    quorum: Callable[[int], int] = maioria
    timeout_resposta: float = 0.100

    @classmethod
    def do_ambiente(cls):
        valores = ler_configuracao()
        return cls(max_pendentes=int(valores.get('SD_FE_MAX_PENDENTES', '64')),
                   retransmissao=float(valores.get('SD_RETRANSMISSAO_S', '0.05')),
                   timeout_resposta=float(valores.get('SD_FE_RESPOSTA_S', '0.1')))

    def __post_init__(self):
        if (type(self.max_pendentes) is not int or self.max_pendentes < 1
                or not math.isfinite(self.retransmissao) or self.retransmissao <= 0
                or not math.isfinite(self.timeout_resposta) or self.timeout_resposta <= 0):
            raise ValueError('Limites do frontend devem ser positivos e finitos')


class TransporteFrontend(Protocol):
    def enviar_operacao(self, operacao: Operacao) -> None: ...
    def enviar_ack(self, cliente: Endereco, sessao: UUID,
                   resultado: ResultadoCliente) -> None: ...
    def enviar_descoberta(self, cliente: Endereco, sessao: UUID) -> None: ...
    def enviar_estado(self, replica: int, visao: VisaoCluster, estado: EstadoRecuperado) -> None: ...
    def propagar_topologia(self, visao: VisaoCluster) -> None: ...


@dataclass
class _Pendente:
    operacao: Operacao
    respostas: Dict[int, Tuple[int, int]] = field(default_factory=dict)
    divergentes: set = field(default_factory=set)
    prazo_resposta: float | None = None


class Frontend:
    def __init__(self, transporte: TransporteFrontend, interface,
                 config=None, relogio=time.monotonic, estado=None):
        self.transporte = transporte
        self.ui = interface
        self.config = config or ConfigFrontend.do_ambiente()
        self.relogio = relogio
        self.dados = estado if estado is not None else EstadoServidor()
        self._cond = threading.Condition(self.dados.lock)
        # Barreira de emissão: suspender aguarda envios já iniciados. Não é
        # o lock do estado, e a recepção de votos nunca precisa desta barreira.
        self._emissao = threading.RLock()
        self._ciclo = threading.Lock()
        self._ativo = False
        self._visao = self.dados.visao
        self._seq = self.dados.num_reqs
        self._topologia_pendente = False
        self._pendentes = {}
        self._por_cliente = {}
        self._threads = set()
        self.erros = []

    def _evento(self, nome, **dados):
        self.ui.evento(nome, **dados)

    def ativar(self, visao, estado_recuperado=None):
        """O coordenador garante que o prefixo não contém lacunas/conflitos."""
        e = estado_recuperado if estado_recuperado is not None else self.dados.snapshot()
        quorum = self.config.quorum(len(visao.replicas))
        if type(quorum) is not int or quorum < 1 or (visao.replicas and quorum > len(visao.replicas)):
            raise ValueError('Quórum inválido')
        with self._ciclo, self._emissao:
            with self._cond:
                if self._ativo or self._threads:
                    raise RuntimeError('Suspenda e aguarde os trabalhadores antes de ativar')
                atual = self.dados.visao
                if atual and ((visao.epoca, visao.visao) <=
                              (atual.epoca, atual.visao)):
                    raise ValueError('A nova visão deve avançar a época/versão')
                # A visão inicial vem da descoberta/recuperação do coordenador.
                self.dados.instalar(e)
                self.dados.instalar_visao(visao)
                visao = self.dados.visao
                self._visao, self._quorum = visao, quorum
                self._seq = e.seq
                self._topologia_pendente = False
                self._pendentes.clear()
                self._por_cliente.clear()
                self._ativo = True
            self._evento('ativado', epoca=visao.epoca, visao=visao.visao,
                         replicas=len(visao.replicas), quorum=quorum if visao.replicas else 0)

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
            return self.dados.snapshot()

    def visao_atual(self):
        """Visão corrente, ou None se o FE estiver suspenso."""
        with self._cond:
            return self._visao if self._ativo else None

    def receber_descoberta(self, cliente, sessao):
        if not _endereco(cliente) or not isinstance(sessao, UUID):
            return False
        with self._emissao:
            with self._cond:
                if not self._ativo:
                    return False
                self.dados.registrar(cliente, sessao)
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
                if not self._ativo:
                    return 'inativo'
                if self._topologia_pendente:
                    return 'ocupado'
                anterior = self.dados.resultado(chave)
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
            if ((r.epoca, r.visao) != (v.epoca, v.visao)
                    or r.replica not in v.replicas or r.num_reqs != r.seq
                    or not 1 <= r.seq <= self._seq):
                return False
            p = self._pendentes.get(r.seq)
            if p is None or r.replica in p.divergentes:
                return False
            if p.prazo_resposta is not None and self.relogio() >= p.prazo_resposta:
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
        if self._topologia_pendente:
            return None
        if not self._visao.replicas:
            # O único servidor aplica localmente, sempre sobre o prefixo confirmado.
            # Com RMs ativos, o FE continua exigindo votos e não soma por conta própria.
            if p.operacao.seq != self.dados.num_reqs + 1:
                return None
            return (p.operacao.seq, (self.dados.total_sum + p.operacao.valor) & MASK64)
        if not self._visao.replicas <= p.respostas.keys() | p.divergentes:
            return None
        votos = Counter(p.respostas.values())
        vencedores = [r for r, n in votos.items() if n >= self._quorum]
        return vencedores[0] if len(vencedores) == 1 else None

    def solicitar_recuperacao(self, replica, seq):
        """Atalho local; o receptor de rede usa receber_nack com época/visão."""
        with self._cond:
            if not self._ativo:
                return False
            v = self._visao
        return self.receber_nack(replica, seq, v.epoca, v.visao)

    def receber_nack(self, replica, seq, epoca, visao):
        """Envia tabela completa do prefixo confirmado; pendências são reenviadas."""
        with self._emissao:
            with self._cond:
                if (not self._ativo or replica not in self._visao.replicas
                        or (epoca, visao) != (self._visao.epoca, self._visao.visao)
                        or not _inteiro(seq)):
                    return False
                atual, estado = self._visao, self.dados.snapshot()
            try:
                self.transporte.enviar_estado(replica, atual, estado)
            except OSError as exc:
                self._evento('erro_envio', replica=replica, erro=str(exc))
                return False
            return True

    def informar_membro(self, evento, replica):
        """Recebe eventos do nó. Ingresso/retorno vem da descoberta de servidor."""
        if evento in ('ingresso', 'retorno'):
            return self.preparar_replica(replica)
        if evento != 'falha':
            raise ValueError('Evento de membro desconhecido')
        with self._emissao:
            with self._cond:
                if not self._ativo or replica not in self._visao.replicas:
                    return False
                membros = self._visao.replicas - {replica}
            self._alterar_membros(membros)
            self._evento('falha', replica=replica)
            return True

    def _alterar_membros(self, membros):
        # Mantém as respostas dos sobreviventes para a mesma operação. A nova
        # revisão impede que respostas atrasadas reativem um membro removido.
        with self._cond:
            nova = self._visao.com_ativos(membros, visao=self._visao.visao + 1)
            quorum = self.config.quorum(len(nova.replicas))
            if type(quorum) is not int or not 1 <= quorum <= max(1, len(nova.replicas)):
                raise ValueError('Quórum inválido')
            self.dados.instalar_visao(nova)
            self._visao = nova
            self._quorum = quorum
            self._topologia_pendente = True
            for p in self._pendentes.values():
                p.operacao = replace(p.operacao, visao=nova.visao)
                p.respostas = {r: voto for r, voto in p.respostas.items() if r in membros}
                p.divergentes.intersection_update(membros)
                p.prazo_resposta = None
            self._cond.notify_all()
        self._publicar_topologia()
        self._evento('membros', replicas=sorted(nova.replicas), visao=nova.visao,
                     quorum=quorum if nova.replicas else 0)

    def _publicar_topologia(self, forcar=False):
        if not (self._topologia_pendente or forcar):
            return True
        try:
            log("Publicando topologia")
            self.transporte.propagar_topologia(self._visao)
        except OSError as exc:
            self._evento('erro_envio', erro=str(exc))
            return False
        with self._cond:
            self._topologia_pendente = False
            self._cond.notify_all()
        return True

    def verificar_timeouts(self):
        """Marca ausentes após o prazo da operação, sem disparar eleição."""
        with self._emissao:
            with self._cond:
                if not self._ativo:
                    return frozenset()
            if not self._publicar_topologia():
                return frozenset()
            with self._cond:
                ausentes = set()
                for p in self._pendentes.values():
                    if p.prazo_resposta is not None and self.relogio() >= p.prazo_resposta:
                        ausentes.update(self._visao.replicas - p.respostas.keys() - p.divergentes)
                membros = self._visao.replicas - ausentes
            if ausentes:
                self._alterar_membros(membros)
            for replica in sorted(ausentes):
                self._evento('falha', replica=replica)
            return frozenset(ausentes)

    def preparar_replica(self, replica):
        """Descoberta: envia estado por unicast e publica a visão, sem ACK extra.

        Repetições reenviam os dois pacotes. A entrada só muda após o envio local
        do estado; a instalação remota é uma premissa da comunicação do trabalho.
        """
        with self._emissao:
            with self._cond:
                if (not self._ativo or not _inteiro(replica) or replica > 0xffffffff
                        or replica == self._visao.frontend):
                    return False
                membros = self._visao.replicas | {replica}
                mudou = replica not in self._visao.replicas
                v = (self._visao.com_ativos(membros, visao=self._visao.visao + 1)
                     if mudou else self._visao)
                e = self.dados.snapshot()
            try:
                self.transporte.enviar_estado(replica, v, e)
            except OSError as exc:
                self._evento('erro_envio', replica=replica, erro=str(exc))
                return False
            if mudou:
                self._alterar_membros(membros)
                self._evento('ingresso', replica=replica)
                return not self._topologia_pendente
            return self._publicar_topologia(forcar=True)

    def _executar(self, p):
        prazo = self.relogio()
        try:
            op = p.operacao
            self._evento('recebida', seq=op.seq, cliente=op.cliente, id_req=op.id_req)
            while True:
                self.verificar_timeouts()
                with self._cond:
                    if not self._ativo:
                        return
                    op = p.operacao
                    pronto = self._resultado(p) is not None and op.seq == self.dados.num_reqs + 1
                    restante = prazo - self.relogio()
                    if p.prazo_resposta is not None and p.prazo_resposta > self.relogio():
                        restante = min(restante, p.prazo_resposta - self.relogio())
                    if not pronto and restante > 0:
                        self._cond.wait(restante)
                        continue
                with self._emissao:
                    with self._cond:
                        if not self._ativo:
                            return
                        op = p.operacao
                        voto = self._resultado(p)
                        confirmar = voto is not None and op.seq == self.dados.num_reqs + 1
                        if confirmar:
                            resultado = ResultadoCliente(op.id_req, op.valor, *voto)
                            self.dados.confirmar(op.chave, resultado)
                            del self._pendentes[op.seq]
                            del self._por_cliente[op.chave]
                            self._cond.notify_all()
                    if confirmar:
                        # Guardar antes do envio permite repetir o ACK se ele se perder.
                        self._enviar_ack(op.cliente, op.sessao, resultado)
                        self.ui.requisicao(time.time(), op.cliente[0], 0, op.id_req,
                                           op.valor, resultado.num_reqs, resultado.total_sum)
                        return
                    if not self._topologia_pendente and self._visao.replicas:
                        with self._cond:
                            iniciou = p.prazo_resposta is None
                            if iniciou:
                                p.prazo_resposta = self.relogio() + self.config.timeout_resposta
                        try:
                            self.transporte.enviar_operacao(op)
                        except OSError as exc:
                            with self._cond:
                                if iniciou:
                                    p.prazo_resposta = None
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

"""Estado compartilhado pelo servidor, independentemente do papel FE/RM."""
from dataclasses import dataclass
import ipaddress
import threading
from types import MappingProxyType
from typing import Mapping, Tuple
from uuid import UUID

import src.protocolo as P
from src.utils import log

MASK64 = P.MASK64
ChaveCliente = Tuple[str, int, UUID]
STATUS_ERRO, STATUS_NOVA, STATUS_DUP, STATUS_FORA_ORDEM = -1, 0, 1, 2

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


class EntradaCliente:
    """Armazena o estado da última requisição processada de um cliente."""

    # Define os atributos armazenados em cada entrada.
    __slots__ = ('last_req', 'last_num_reqs', 'last_total_sum', 'last_value')

    def __init__(self):
        # Inicializa os dados do cliente sem requisições processadas.
        self.last_req = 0
        self.last_num_reqs = 0
        self.last_total_sum = 0
        self.last_value = 0


class EstadoServidor:
    """
    Gerencia os dados dos clientes e os totais acumulados pelo servidor.
    Utiliza um lock para manter os dados consistentes entre threads.
    """

    def __init__(self):
        # Impede acessos simultâneos às estruturas compartilhadas.
        self.lock = threading.RLock()

        # Armazena o estado de cada cliente por IP, porta de origem e sessão.
        self.clientes = {}

        # Inicializa a quantidade total de requisições processadas.
        self.num_reqs = 0

        self.total_sum = 0        # Inicializa a soma total dos valores recebidos.
        self.visao = None
        self.endereco_fe = None   # (ip, porta) do FE, aprendido pela origem do datagrama
        self._servidores = {}

    def __str__(self):
        with self.lock:
            v = self.visao
            visao = (f"(época={v.epoca}, visão={v.visao}, fe={v.frontend}, "
                     f"réplicas={sorted(v.replicas)})") if v else "None"
            servidores = {s: ("ativo" if a else "descoberto")
                          for s, a in sorted(self._servidores.items())}
            return (f"EstadoServidor(num_reqs={self.num_reqs}, total_sum={self.total_sum}, "
                    f"clientes={len(self.clientes)}, visao={visao}, "
                    f"endereco_fe={self.endereco_fe}, servidores={servidores})")

    def registrar(self, addr, sessao):
        """Registra uma sessão sem reiniciar seu estado se ela já existir."""

        chave = (addr[0], addr[1], sessao)
        with self.lock:
            # Cria uma entrada somente para clientes ainda não registrados.
            if chave not in self.clientes:
                self.clientes[chave] = EntradaCliente()
                log(f"Cliente {chave} adicionado à tabela de clientes do servidor", prefix="TRACE")

    def processar(self, addr, sessao, id_req, valor):
        """Valida a ordem da requisição e atualiza os totais quando necessário."""

        # Protege a consulta e a atualização do estado compartilhado.
        with self.lock:
            # Recupera os dados do cliente.
            e = self.clientes.get((addr[0], addr[1], sessao))

            # Rejeita clientes que ainda não foram registrados.
            if e is None:
                log(f"Cliente {addr}, sessão {sessao} não registrada", prefix="WARNG")
                return STATUS_ERRO, None, 0

            # Calcula o próximo ID esperado para esse cliente.
            esperado = e.last_req + 1

            # Processa somente a próxima requisição esperada.
            if id_req == esperado:
                # Atualiza a quantidade global de requisições.
                self.num_reqs += 1

                # Atualiza a soma global, limitando o resultado a 64 bits.
                self.total_sum = (self.total_sum + valor) & P.MASK64

                # Atualiza o estado da última requisição do cliente.
                e.last_req = id_req
                e.last_value = valor
                e.last_num_reqs = self.num_reqs
                e.last_total_sum = self.total_sum

                # Informa que uma nova requisição foi processada.
                log(f"Id da requisição ({id_req}) igual ao id esperado (e.last_req+1={esperado}")
                return STATUS_NOVA, e, esperado

            # Identifica requisições já processadas, sem somar novamente.
            if id_req < esperado:
                log(f"Id da requisição ({id_req}) menor que o id esperado (e.last_req+1={esperado}")
                return STATUS_DUP, e, esperado

            # Identifica requisições recebidas fora da ordem esperada.
            log(f"Id da requisição ({id_req}) MAIOR que o id esperado (e.last_req+1={esperado}", prefix="WARNG")
            return STATUS_FORA_ORDEM, e, esperado

    def resultado(self, chave):
        with self.lock:
            e = self.clientes.get(chave)
            if e is None:
                return ResultadoCliente()
            return ResultadoCliente(e.last_req, e.last_value, e.last_num_reqs, e.last_total_sum)

    def snapshot(self):
        """Cópia atômica e imutável; rede e serialização acontecem fora do lock."""
        with self.lock:
            clientes = {chave: self.resultado(chave) for chave in self.clientes}
            return EstadoRecuperado(self.num_reqs, self.total_sum, MappingProxyType(clientes))

    def membros(self):
        with self.lock:
            return frozenset(s for s, ativo in self._servidores.items() if ativo)

    @property
    def servidores(self):
        """Fotografia ID -> ativo; preserva os servidores que ficaram inativos."""
        with self.lock:
            return MappingProxyType(dict(self._servidores))

    def registrar_servidor(self, id_servidor):
        """A descoberta registra o ID numérico do IPv4, ainda sem direito a voto."""
        if type(id_servidor) is not int or not 0 <= id_servidor <= 0xffffffff:
            raise ValueError('ID de servidor deve representar um IPv4')
        with self.lock:
            if id_servidor in self._servidores:
                return False
            self._servidores[id_servidor] = False
            return True

    def atualizar_visao(self, visao):
        """Atualização local do FE; não cria entradas a partir de respostas."""
        with self.lock:
            ativos = visao.replicas | {visao.frontend}
            if not ativos <= self._servidores.keys():
                raise ValueError('Servidor não registrado pela descoberta')
            self.set_servidores(visao, {s: s in ativos for s in self._servidores})

    def set_servidores(self, visao, servidores):
        """Instala tabela propagada pelo FE; o receptor valida sua origem.

        Versão e tabela são instaladas juntas para não misturar duas topologias.
        Chamadas repetidas são idempotentes; versões antigas são descartadas.
        """
        tabela = dict(servidores)
        if any(type(s) is not int or not 0 <= s <= 0xffffffff or type(a) is not bool
               for s, a in tabela.items()):
            raise ValueError('Tabela de servidores inválida')
        ativos = frozenset(s for s, a in tabela.items() if a)
        if ativos != visao.replicas | {visao.frontend}:
            raise ValueError('Tabela e visão não correspondem')
        with self.lock:
            if self.visao is not None:
                anterior = (self.visao.epoca, self.visao.visao)
                versao = (visao.epoca, visao.visao)
                if versao < anterior:
                    return False
                if versao == anterior:
                    if visao != self.visao or tabela != self._servidores:
                        raise ValueError('Topologias diferentes na mesma versão')
                    return False
#            if not self._servidores.keys() <= tabela.keys():
#                raise ValueError('Tabela perdeu servidores conhecidos')
            for s in self._servidores.keys() - tabela.keys():
                tabela[s] = False
            self._servidores = tabela
            self.visao = visao
            return True

    @property
    def servidores_ativos(self):
        """IDs numéricos de IP; inclui o FE. A cópia não permite edição externa."""
        return self.membros()

    def confirmar(self, chave, resultado):
        with self.lock:
            if (resultado.num_reqs != self.num_reqs + 1
                    or resultado.id_req != self.resultado(chave).id_req + 1):
                raise ValueError('Confirmação fora da ordem do estado')
            e = EntradaCliente()
            e.last_req, e.last_value = resultado.id_req, resultado.valor
            e.last_num_reqs, e.last_total_sum = resultado.num_reqs, resultado.total_sum
            self.clientes[chave] = e
            self.num_reqs, self.total_sum = resultado.num_reqs, resultado.total_sum

    def instalar(self, estado):
        """Instala tabela completa validada; chamar antes de ativar FE/RM."""
        clientes = dict(estado.clientes)
        if not _inteiro(estado.seq) or not _inteiro(estado.total_sum):
            raise ValueError('Estado recuperado inválido')
        if estado.seq == 0 and estado.total_sum != 0:
            raise ValueError('Estado inicial deve estar zerado')
        for chave, r in clientes.items():
            if (not isinstance(chave, tuple) or len(chave) != 3
                    or not _endereco(chave[:2]) or not isinstance(chave[2], UUID)
                    or not isinstance(r, ResultadoCliente)
                    or not all(_inteiro(x) for x in (r.id_req, r.valor, r.num_reqs, r.total_sum))
                    or r.num_reqs > estado.seq or r.id_req > r.num_reqs
                    or (r.id_req == 0 and r != ResultadoCliente())
                    or (r.id_req > 0 and r.valor == 0)):
                raise ValueError('Tabela de deduplicação inválida')
        if (sum(r.id_req for r in clientes.values()) != estado.seq
                or (estado.seq and not any(r.num_reqs == estado.seq and
                    r.total_sum == estado.total_sum for r in clientes.values()))):
            raise ValueError('Recuperação incompleta: falta deduplicação do prefixo')
        with self.lock:
            if estado.seq < self.num_reqs or (estado.seq == self.num_reqs and
                                            estado.total_sum != self.total_sum):
                raise ValueError('Recuperação perdeu ou alterou resultado confirmado')
            for chave in self.clientes:
                anterior = self.resultado(chave)
                novo = clientes.get(chave, ResultadoCliente())
                if (novo.id_req < anterior.id_req or
                        (novo.id_req == anterior.id_req and novo != anterior)):
                    raise ValueError('Recuperação perdeu ou alterou resultado confirmado')
            tabela = {}
            for chave, r in clientes.items():
                e = EntradaCliente()
                e.last_req, e.last_value = r.id_req, r.valor
                e.last_num_reqs, e.last_total_sum = r.num_reqs, r.total_sum
                tabela[chave] = e
            self.clientes = tabela
            self.num_reqs, self.total_sum = estado.seq, estado.total_sum

    def instalar_visao(self, nova, origem=None):
        """Topologia: aceita visão igual ou mais nova que a atual."""
        with self.lock:
            atual = self.visao
            if atual is not None and (nova.epoca, nova.visao) < (atual.epoca, atual.visao):
                log(f"Visão não instalada: ({nova.epoca}, {nova.visao}) < ({atual.epoca}, {atual.visao})")
                return False
            self.visao = nova
            if origem is not None:
                self.endereco_fe = origem
            log(f"Nova visão instalada com sucesso: visao={self.visao}, fe={self.endereco_fe}") 
            return True

    def instalar_estado(self, chave_visao, estado):
        """Atualização completa. Não altera a visão; ela chega pela topologia.

        Se o RM já está à frente do prefixo confirmado do FE, mantém a tabela local.
        Levanta ValueError se o estado for inválido (nada é alterado).
        """
        with self.lock:
            atual = self.visao
            if atual is not None and chave_visao < (atual.epoca, atual.visao):
                return False
            if estado.seq >= self.num_reqs:
                self.instalar(estado)
            return True


"""Constantes do .env local; variáveis do ambiente têm precedência.

Parte 1: leitura da configuração e parâmetros do cliente.
Parte 2: parâmetros validados do cluster e cálculo da porta
de comunicação entre os nós.

O módulo não depende de outros módulos do projeto para evitar
ciclos de importação.
"""
import ipaddress
import math
import os
from dataclasses import dataclass
from pathlib import Path


def ler_configuracao(caminho=None, ambiente=None):
    valores = {}
    arquivo = Path(caminho) if caminho is not None else Path(__file__).with_name('.env')

    # Carrega as configurações do arquivo local.
    if arquivo.exists():
        for linha in arquivo.read_text(encoding='utf-8').splitlines():
            linha = linha.split('#', 1)[0].strip()
            if not linha:
                continue
            nome, separador, valor = linha.partition('=')
            if not separador or not nome.strip().startswith('SD_'):
                raise ValueError(f'Configuração inválida: {linha}')
            valores[nome.strip()] = valor.strip()

    # Variáveis do ambiente substituem as do arquivo.
    valores.update(os.environ if ambiente is None else ambiente)
    return valores


def parametros_cliente():
    valores = ler_configuracao()
    timeout = float(valores.get('SD_TIMEOUT_MS', '50')) / 1000
    tentativas = int(valores.get('SD_K_REDISCOVERY', '3'))

    # Garante valores válidos para comunicação com o cliente.
    if not math.isfinite(timeout) or timeout <= 0 or tentativas < 1:
        raise ValueError('Timeout e tentativas devem ser positivos')
    return timeout, tentativas


# ----------------------------------------------------------------------------
# Parte 2 - cluster (FE + RMs)
# ----------------------------------------------------------------------------

def _ler(valores, nome, padrao, conversor):
    """Lê e converte uma variável; o erro cita o nome da variável."""
    bruto = valores.get(nome, padrao)
    try:
        return conversor(bruto)
    except (TypeError, ValueError) as exc:
        raise ValueError(f'{nome} inválido: {bruto!r}') from exc


def _float(valor):
    numero = float(valor)
    if not math.isfinite(numero):
        raise ValueError('número não finito')
    return numero


def _bool(valor):
    texto = str(valor).strip().lower()
    if texto in ('1', 'true', 'sim', 'yes', 'on'):
        return True
    if texto in ('0', 'false', 'nao', 'não', 'no', 'off', ''):
        return False
    raise ValueError('booleano inválido')


def _ipv4(valor):
    return str(ipaddress.IPv4Address(str(valor).strip()))


def _ipv4_opcional(valor):
    texto = str(valor).strip()
    return _ipv4(texto) if texto else None


def _lista_ipv4(valor):
    itens = [x.strip() for x in str(valor).split(',') if x.strip()]
    return tuple(_ipv4(x) for x in itens)


def _multicast(valor):
    ip = _ipv4(valor)
    if not ipaddress.IPv4Address(ip).is_multicast:
        raise ValueError('não é um endereço multicast')
    return ip


@dataclass(frozen=True)
class ConfigCluster:
    """Parâmetros do cluster, já convertidos e validados (ver ``.env``)."""

    # Intervalos para detecção de falhas.
    heartbeat_s: float = 0.3
    timeout_fe_s: float = 1.5
    timeout_rm_s: float = 1.5

    # Configurações de eleição e inicialização.
    timeout_eleicao_s: float = 0.3
    eleicao_tentativas: int = 2
    bootstrap_s: float = 2.0

    # Configurações de rede.
    porta_cluster_offset: int = 1
    rcvbuf: int = 16 * 1024 * 1024
    ip_local: str | None = None
    peers: tuple = ()

    # Limites e intervalos da replicação.
    log_ops_max: int = 200000
    nack_espera_s: float = 0.02
    retransmissao_s: float = 0.05
    fe_resposta_s: float = 0.1
    sync_timeout_s: float = 1.0
    fe_max_pendentes: int = 64
    rm_max_pendentes: int = 256

    # Configurações de comunicação multicast.
    multicast: bool = False
    multicast_grupo: str = '224.1.1.1'
    multicast_ttl: int = 1

    def __post_init__(self):
        # Valida os intervalos de tempo.
        positivos = ('heartbeat_s', 'timeout_fe_s', 'timeout_rm_s', 'timeout_eleicao_s',
                     'bootstrap_s', 'nack_espera_s', 'retransmissao_s', 'fe_resposta_s',
                     'sync_timeout_s')
        for nome in positivos:
            valor = getattr(self, nome)
            if not math.isfinite(valor) or valor <= 0:
                raise ValueError(f'{nome} deve ser positivo e finito')

        # Valida limites que devem ser inteiros positivos.
        for nome in ('eleicao_tentativas', 'porta_cluster_offset', 'rcvbuf',
                     'log_ops_max', 'fe_max_pendentes', 'rm_max_pendentes'):
            valor = getattr(self, nome)
            if type(valor) is not int or valor < 1:
                raise ValueError(f'{nome} deve ser um inteiro >= 1')

        if not 1 <= self.multicast_ttl <= 255:
            raise ValueError('multicast_ttl deve estar entre 1 e 255')

        # Evita declarar falha por causa de um único heartbeat perdido.
        if self.timeout_fe_s <= self.heartbeat_s or self.timeout_rm_s <= self.heartbeat_s:
            raise ValueError('Os timeouts de falha devem ser maiores que o intervalo de heartbeat')

    @property
    def heartbeat_tentativas(self):
        """Heartbeats consecutivos perdidos até declarar falha.

        Compatível com ``Heartbeat(fsm, sock, grupo, intervalo, tentativas)``,
        cujo limite é ``intervalo * tentativas`` (>= ``timeout_fe_s``).
        """
        return max(1, math.ceil(round(self.timeout_fe_s / self.heartbeat_s, 9)))


def parametros_cluster(valores=None):
    """Lê o ``.env`` (e o ambiente) e devolve um ``ConfigCluster`` validado."""
    v = ler_configuracao() if valores is None else valores
    padrao = ConfigCluster()

    # Converte cada variável usando seu valor padrão correspondente.
    return ConfigCluster(
        heartbeat_s=_ler(v, 'SD_HEARTBEAT_S', padrao.heartbeat_s, _float),
        timeout_fe_s=_ler(v, 'SD_TIMEOUT_FE_S', padrao.timeout_fe_s, _float),
        timeout_rm_s=_ler(v, 'SD_TIMEOUT_RM_S', padrao.timeout_rm_s, _float),
        timeout_eleicao_s=_ler(v, 'SD_TIMEOUT_ELEICAO_S', padrao.timeout_eleicao_s, _float),
        eleicao_tentativas=_ler(v, 'SD_ELEICAO_TENTATIVAS', padrao.eleicao_tentativas, int),
        bootstrap_s=_ler(v, 'SD_BOOTSTRAP_S', padrao.bootstrap_s, _float),
        porta_cluster_offset=_ler(v, 'SD_PORTA_CLUSTER_OFFSET', padrao.porta_cluster_offset, int),
        rcvbuf=_ler(v, 'SD_RCVBUF', padrao.rcvbuf, int),
        ip_local=_ler(v, 'SD_IP_LOCAL', '', _ipv4_opcional),
        peers=_ler(v, 'SD_PEERS', '', _lista_ipv4),
        log_ops_max=_ler(v, 'SD_LOG_OPS_MAX', padrao.log_ops_max, int),
        nack_espera_s=_ler(v, 'SD_NACK_ESPERA_S', padrao.nack_espera_s, _float),
        retransmissao_s=_ler(v, 'SD_RETRANSMISSAO_S', padrao.retransmissao_s, _float),
        fe_resposta_s=_ler(v, 'SD_FE_RESPOSTA_S', padrao.fe_resposta_s, _float),
        sync_timeout_s=_ler(v, 'SD_SYNC_TIMEOUT_S', padrao.sync_timeout_s, _float),
        fe_max_pendentes=_ler(v, 'SD_FE_MAX_PENDENTES', padrao.fe_max_pendentes, int),
        rm_max_pendentes=_ler(v, 'SD_RM_MAX_PENDENTES', padrao.rm_max_pendentes, int),
        multicast=_ler(v, 'SD_MULTICAST', '0', _bool),
        multicast_grupo=_ler(v, 'SD_MULTICAST_GRUPO', padrao.multicast_grupo, _multicast),
        multicast_ttl=_ler(v, 'SD_MULTICAST_TTL', padrao.multicast_ttl, int),
    )


def porta_cluster(porta_clientes, config=None):
    """Porta UDP do canal intra-cluster, a partir da porta dos clientes."""
    offset = (config or parametros_cluster()).porta_cluster_offset
    porta = porta_clientes + offset

    # Garante que a porta calculada esteja dentro do intervalo UDP.
    if not 1 <= porta_clientes <= 65535 or not 1 <= porta <= 65535:
        raise ValueError(f'Porta do cluster fora do intervalo UDP: {porta}')
    return porta

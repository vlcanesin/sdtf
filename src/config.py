"""Constantes do .env local; variáveis do ambiente têm precedência."""
import os
import math
from pathlib import Path


def ler_configuracao(caminho=None, ambiente=None):
    valores = {}
    arquivo = Path(caminho) if caminho is not None else Path(__file__).with_name('.env')
    if arquivo.exists():
        for linha in arquivo.read_text(encoding='utf-8').splitlines():
            linha = linha.split('#', 1)[0].strip()
            if not linha:
                continue
            nome, separador, valor = linha.partition('=')
            if not separador or not nome.strip().startswith('SD_'):
                raise ValueError(f'Configuração inválida: {linha}')
            valores[nome.strip()] = valor.strip()
    valores.update(os.environ if ambiente is None else ambiente)
    return valores


def parametros_cliente():
    valores = ler_configuracao()
    timeout = float(valores.get('SD_TIMEOUT_MS', '50')) / 1000
    tentativas = int(valores.get('SD_K_REDISCOVERY', '3'))
    if not math.isfinite(timeout) or timeout <= 0 or tentativas < 1:
        raise ValueError('Timeout e tentativas devem ser positivos')
    return timeout, tentativas

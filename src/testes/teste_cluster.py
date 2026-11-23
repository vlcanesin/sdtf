"""Executa testes do frontend. Réplicas/eleição reais ainda não integradas.

Uso: python3 -m src.testes.teste_cluster [--udp]
Pode ser chamado de qualquer diretório. --udp inclui sockets em loopback.
"""
import argparse
from pathlib import Path
import sys
import unittest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--udp', action='store_true', help='inclui testes UDP locais')
    args = parser.parse_args()
    raiz = Path(__file__).resolve().parents[2]
    testes = raiz / 'test'
    sys.path.insert(0, str(raiz))
    sys.path.insert(0, str(testes))
    nomes = ['test_frontend', 'test_frontend_membros', 'test_estado_servidores', 'test_config',
             'test_frontend_cluster', 'test_cliente_failover', 'test_sessoes',
             'test_transporte_frontend']
    if args.udp:
        nomes += ['test_frontend_udp', 'test_sessoes_udp', 'test_descoberta_cluster_udp',
                  'test_anel_udp', 'test_transporte_cluster_udp']
    print('Réplicas de soma simuladas; --udp testa transporte, descoberta, anel e multicast locais. '
          'Não valida multicast/heartbeat no laboratório.', flush=True)
    suite = unittest.defaultTestLoader.loadTestsFromNames(nomes)
    resultado = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if resultado.wasSuccessful() else 1


if __name__ == '__main__':
    sys.exit(main())

"""Executa testes do frontend, RM e coordenação; --udp inclui processos reais.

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
             'test_transporte_frontend', 'test_replica_manager', 'test_recuperacao_cluster',
             'test_frontend_unico', 'test_estado_limites']
    if args.udp:
        nomes += ['test_frontend_udp', 'test_sessoes_udp', 'test_descoberta_cluster_udp',
                  'test_anel_udp', 'test_transporte_cluster_udp', 'test_no_cluster_udp']
    print('Inclui FE e RMs reais; --udp testa três processos, multicast e queda do FE. '
          'Os tempos e a rede do laboratório ainda precisam de validação.', flush=True)
    suite = unittest.defaultTestLoader.loadTestsFromNames(nomes)
    resultado = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if resultado.wasSuccessful() else 1


if __name__ == '__main__':
    sys.exit(main())

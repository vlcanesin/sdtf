"""Executa testes do frontend. Réplicas/eleição reais ainda não integradas.

Uso: python3 src/teste_cluster.py [--udp]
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
    raiz = Path(__file__).resolve().parents[1]
    testes = raiz / 'test'
    sys.path.insert(0, str(raiz))
    sys.path.insert(0, str(testes))
    nomes = ['test_frontend', 'test_frontend_membros', 'test_estado_servidores', 'test_config',
             'test_frontend_cluster', 'test_cliente_failover', 'test_sessoes']
    if args.udp:
        nomes += ['test_frontend_udp', 'test_sessoes_udp']
    print('Frontend: réplicas e promoção simuladas; não valida multicast nem eleição real.', flush=True)
    suite = unittest.defaultTestLoader.loadTestsFromNames(nomes)
    resultado = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if resultado.wasSuccessful() else 1


if __name__ == '__main__':
    sys.exit(main())

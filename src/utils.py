
"""utils.py - Funções auxiliares compartilhadas por todo o projeto.

Parte 1: registro de logs e configuração de saída.
Parte 2: conversão de endereços IPv4, identificação dos servidores
e criação dos sockets UDP e multicast.
"""
import ipaddress
import os
import socket
import struct
import sys

from src.config import ler_configuracao


# Controla a exibição dos logs durante a execução.
_logs_ativos = True


def logs_ativos():
    """Indica se ``log`` está escrevendo no stderr."""
    return _logs_ativos


def log(message, prefix="DEBUG"):
    # Evita o processamento da mensagem quando os logs estão desativados.
    if not _logs_ativos:
        return

    # Obtém as informações do ponto onde o log foi chamado.
    caller_frame = sys._getframe(1)
    file_name = os.path.basename(caller_frame.f_code.co_filename)
    line_number = caller_frame.f_lineno
    func_name = caller_frame.f_code.co_name

    print(f"[{prefix}]({file_name}:{line_number} in {func_name}()) {message}", file=sys.stderr)


def configurar_stderr(show_logs):
    """Descarta os logs de stderr, a menos que --show_logs esteja ativa."""
    global _logs_ativos

    if show_logs:
        _logs_ativos = True
        return

    # Desativa os logs e redireciona a saída para /dev/null.
    _logs_ativos = False
    sys.stderr.flush()
    sys.stderr = open(os.devnull, 'w')


# ----------------------------------------------------------------------------
# Identidade dos servidores no anel (Parte 2)
# ----------------------------------------------------------------------------

def ip_para_id(ip):
    """IPv4 em texto -> ID numérico. IPs maiores têm maior precedência.

    Compara números, não texto: '10.0.0.10' > '10.0.0.9'. Mesma conversão usada
    por ``EstadoServidor`` (``int(ipaddress.IPv4Address(ip))``).
    """
    return int(ipaddress.IPv4Address(ip))


def id_para_ip(id_servidor):
    """ID numérico -> IPv4 em texto. Levanta ValueError se fora de 32 bits."""
    if type(id_servidor) is not int or not 0 <= id_servidor <= 0xffffffff:
        raise ValueError('ID de servidor deve representar um IPv4')
    return str(ipaddress.IPv4Address(id_servidor))


def ip_local(ip_configurado=None):
    """IPv4 deste servidor.

    Ordem: argumento, ``SD_IP_LOCAL`` (.env/ambiente), rota padrão do sistema
    (um ``connect`` em UDP escolhe a interface sem enviar nenhum pacote) e, por
    último, 127.0.0.1.
    """
    if ip_configurado is None:
        ip_configurado = ler_configuracao().get('SD_IP_LOCAL', '').strip() or None
    if ip_configurado:
        return str(ipaddress.IPv4Address(ip_configurado))

    # Descobre a interface utilizada pela rota padrão do sistema.
    sonda = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sonda.connect(('192.0.2.1', 9))  # TEST-NET-1: nada é transmitido
        ip = sonda.getsockname()[0]
        return ip if ip != '0.0.0.0' else '127.0.0.1'
    except OSError:
        return '127.0.0.1'
    finally:
        sonda.close()


# ----------------------------------------------------------------------------
# Sockets (Parte 2)
# ----------------------------------------------------------------------------

def _ajustar_rcvbuf(sock, rcvbuf):
    if not rcvbuf:
        return
    try:
        # Ajusta o buffer para receber datagramas UDP.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
    except OSError as exc:
        log(f"Não foi possível ajustar o buffer de recepção: {exc}", prefix="WARNG")


def criar_socket_udp(porta=0, ip='', broadcast=False, rcvbuf=None):
    """Socket UDP ligado a (ip, porta); ``ip=''`` liga a todas as interfaces."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        # Permite reutilizar a porta e habilita broadcast quando necessário.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if broadcast:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        _ajustar_rcvbuf(sock, rcvbuf)
        sock.bind((ip, porta))
    except OSError:
        # Fecha o socket se a configuração ou associação falhar.
        sock.close()
        raise
    return sock


def criar_socket_multicast(grupo, porta, interface='0.0.0.0', ttl=1,
                           rcvbuf=None, loopback=True):
    """Socket UDP que recebe e envia no grupo multicast ``grupo:porta``.

    ``loopback=True`` entrega ao próprio nó o que ele envia (o Heartbeat ignora
    o próprio pacote pelo token). Vários servidores na mesma máquina podem
    participar do mesmo grupo graças a SO_REUSEADDR/SO_REUSEPORT.
    """
    # Verifica se o endereço informado pertence à faixa multicast.
    if not ipaddress.IPv4Address(grupo).is_multicast:
        raise ValueError(f'{grupo} não é um endereço multicast')

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    try:
        # Permite que vários processos utilizem a mesma porta multicast.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, 'SO_REUSEPORT'):
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except OSError:
                pass
        _ajustar_rcvbuf(sock, rcvbuf)

        try:
            # Tenta associar o socket diretamente ao grupo multicast.
            sock.bind((grupo, porta))
        except OSError:
            sock.bind(('', porta))

        # Configura o alcance e a entrega local dos pacotes multicast.
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, ttl)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1 if loopback else 0)

        # Define a interface de rede utilizada pelo multicast.
        if interface != '0.0.0.0':
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF,
                            socket.inet_aton(interface))

        # Inscreve o socket no grupo para receber seus datagramas.
        mreq = struct.pack('4s4s', socket.inet_aton(grupo), socket.inet_aton(interface))
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
    except OSError:
        sock.close()
        raise
    return sock

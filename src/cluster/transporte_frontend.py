"""Adapta os pacotes externos da Parte 1 aos contratos do frontend.

O nó continua sendo dono dos sockets. Multicast e recuperação são callbacks
fornecidos pelos módulos do cluster; este adaptador não cria outro protocolo.

Exemplo de instância TransporteFrontendUDP:

    transporte = TransporteFrontendUDP(
        sock_clientes,
        enviar_operacao_multicast(sock_cluster, ('224.0.0.1', porta_cluster)),
        enviar_estado_unicast(sock_cluster, endereco_ipv4(porta_cluster)),
        propagar_por_multicast(sock_cluster, ('224.0.0.1', porta_cluster))
    )
    descoberta_fe = DescobertaFrontend(frontend)

"""
import ipaddress

import src.cmn.protocolo as P
from src.cluster.frontend import RespostaReplica
from src.utils import log


class TransporteFrontendUDP:
    def __init__(self, socket_clientes, enviar_operacao, enviar_estado, propagar_topologia):
        self._enviar = P.make_sender(socket_clientes)
        self._operacao = enviar_operacao
        self._estado = enviar_estado
        self._topologia = propagar_topologia

    def enviar_operacao(self, operacao):
        self._operacao(operacao)

    def enviar_estado(self, replica, visao, estado):
        self._estado(replica, visao, estado)

    def propagar_topologia(self, visao):
        self._topologia(visao)

    def enviar_ack(self, cliente, sessao, resultado):
        return self._enviar(P.pack_ack(sessao, resultado.id_req,
                                      resultado.num_reqs, resultado.total_sum), cliente)

    def enviar_descoberta(self, cliente, sessao):
        return self._enviar(P.pack_descoberta_ack(sessao), cliente)


def endereco_ipv4(porta):
    """Cria endereco_de(id_replica) -> (ip, porta), supondo que o ID da réplica
    seja o IPv4 como inteiro de 32 bits. Ajuste se calcula_id_servidor for outro."""
    def endereco_de(replica):
        return (str(ipaddress.IPv4Address(replica)), porta)
    return endereco_de


def propagar_por_multicast(sock, destino):
    """Callback de propagar_topologia: envia só a visão ao grupo multicast.

    Levanta OSError em falha; o Frontend mantém _topologia_pendente e
    tenta de novo em verificar_timeouts().
    """
    def propagar(visao):
        log(f"descoberta_fe_ack enviado a {destino}")
        sock.sendto(P.pack_descoberta_fe_ack(visao), destino)
    return propagar


def enviar_operacao_multicast(sock, destino):
    """Serializa a operação no protocolo comum e a envia ao grupo do cluster.

    O nó configura a interface/grupo do socket. Reenvios são decididos pelo FE
    e conservam a sequência e a identidade do pedido.
    """
    enviar = P.make_sender(sock)

    def operacao(op):
        enviar(P.pack_operacao(op.epoca, op.visao, op.seq, op.cliente,
                               op.sessao, op.id_req, op.valor), destino)
    return operacao


def enviar_estado_unicast(sock, endereco_de):
    """Callback de enviar_estado: um datagrama UDP com a tabela completa.

    Levanta OSError se o estado não couber ou o envio falhar; o Frontend
    registra 'erro_envio' e preparar_replica devolve False.
    """
    def enviar(replica, visao, estado):
        sock.sendto(P.pack_estado(visao, estado), endereco_de(replica))
    return enviar


def encaminhar_cliente(frontend, dados, origem):
    """Chamado pelo único receptor do canal externo, inclusive após promoção."""
    mensagem = P.unpack(dados)
    if mensagem is None:
        return 'invalida'
    if mensagem[0] == P.MSG_DESCOBERTA:
        return frontend.receber_descoberta(origem, mensagem[1])
    if mensagem[0] == P.MSG_REQUISICAO:
        return frontend.receber_requisicao(origem, *mensagem[1:])
    return 'inesperada'


def encaminhar_cluster(descoberta_fe, dados, origem):
    """Despacha descoberta, votos e NACKs no único receptor do cluster no FE.

    O ID declarado deve corresponder ao IPv4 de origem. A validação de membro,
    época, visão e sequência pertence ao Frontend. Isso não autentica a rede.
    """
    mensagem = P.unpack(dados)
    if mensagem is None:
        return 'invalida'
    tipo = mensagem[0]
    if tipo == P.MSG_DESCOBERTA_FE:
        return descoberta_fe.tratar(origem)
    if tipo in (P.MSG_RESPOSTA, P.MSG_NACK):
        replica = mensagem[4] if tipo == P.MSG_RESPOSTA else mensagem[1]
        if int(ipaddress.IPv4Address(origem[0])) != replica:
            log(f'ID de réplica incompatível com origem {origem}', prefix='WARNG')
            return False
        frontend = descoberta_fe.frontend
        if tipo == P.MSG_RESPOSTA:
            return frontend.receber_resposta(RespostaReplica(*mensagem[1:]))
        return frontend.receber_nack(*mensagem[1:])
    return 'inesperada'

"""Adapta os pacotes externos da Parte 1 aos contratos do frontend.

O nó continua sendo dono dos sockets. Multicast e recuperação são callbacks
fornecidos pelos módulos do cluster; este adaptador não cria outro protocolo.
"""
import src.protocolo as P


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

    def propagar_topologia(self, visao, servidores):
        self._topologia(visao, servidores)

    def enviar_ack(self, cliente, sessao, resultado):
        return self._enviar(P.pack_ack(sessao, resultado.id_req,
                                      resultado.num_reqs, resultado.total_sum), cliente)

    def enviar_descoberta(self, cliente, sessao):
        return self._enviar(P.pack_descoberta_ack(sessao), cliente)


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

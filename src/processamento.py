"""
processamento.py - Subserviço de Processamento (lado servidor e lado cliente).

Garantia "exatamente uma vez": o servidor só soma a requisição cujo id é
last_req + 1 da sessão do cliente. Duplicatas e mensagens fora de ordem NÃO alteram o
acumulador; apenas recebem um ACK com o último id processado.
"""

import socket
import threading
import time

import src.protocolo as P
from src.utils import log, calcula_id_servidor

# Define os status possíveis para o processamento de uma requisição.
STATUS_ERRO, STATUS_NOVA, STATUS_DUP, STATUS_FORA_ORDEM = -1, 0, 1, 2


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
        self.lock = threading.Lock()

        # Armazena o estado de cada cliente por IP, porta de origem e sessão.
        self.clientes = {}

        # Armazena os servidores que já estiveram ativos em algum momento
        self.servidores = []

        # Inicializa a quantidade total de requisições processadas.
        self.num_reqs = 0

        # Inicializa a soma total dos valores recebidos.
        self.total_sum = 0

    def registrar(self, addr, sessao):
        """Registra uma sessão sem reiniciar seu estado se ela já existir."""

        chave = (addr[0], addr[1], sessao)
        with self.lock:
            # Cria uma entrada somente para clientes ainda não registrados.
            if chave not in self.clientes:
                self.clientes[chave] = EntradaCliente()
                log(f"Cliente {chave} adicionado à tabela de clientes do servidor", prefix="TRACE")

    def set_servidores(self, servidores):
        """Função chamada pelos replica managers ao receberem o ACK do frontend"""
        self.servidores = servidores

    def registrar_servidor(self, addr):
        """Registra um servidor na tabela. Executada unicamente pelo frontend ativo"""

        with self.lock:
            id_servidor = calcula_id_servidor(addr[0])
            if id_servidor not in self.servidores:
                self.servidores.append(id_servidor)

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


class ProcessamentoServidor:
    """Processa requisições dos clientes, envia ACKs e atualiza a interface."""

    def __init__(self, estado, sock, ui):
        # Armazena o estado compartilhado do servidor.
        self.estado = estado

        # Prepara a função de envio de mensagens do protocolo.
        self.send = P.make_sender(sock)

        # Armazena a interface para exibir os eventos.
        self.ui = ui

    def tratar(self, addr, sessao, id_req, valor):
        """Processa uma requisição recebida e envia a confirmação ao cliente."""

        # Valida a requisição e atualiza o estado, se necessário.
        status, e, esperado = self.estado.processar(addr, sessao, id_req, valor)

        # Ignora requisições de clientes não registrados.
        if status == STATUS_ERRO:
            return

        # Envia um ACK com o último ID e os totais registrados para o cliente.
        self.send(
            P.pack_ack(sessao, e.last_req, e.last_num_reqs, e.last_total_sum),
            addr
        )
        log(f"ACK enviado ao cliente {addr}, sessão {sessao}")

        # Exibe na interface os dados de uma nova requisição processada.
        if status == STATUS_NOVA:
            self.ui.requisicao(
                time.time(), addr[0], status, id_req, valor,
                e.last_num_reqs, e.last_total_sum
            )

        # Exibe novamente os dados da última requisição em caso de duplicata.
        elif status == STATUS_DUP:
            self.ui.requisicao(
                time.time(), addr[0], status, e.last_req, e.last_value,
                e.last_num_reqs, e.last_total_sum
            )

        # Exibe requisições recebidas fora da ordem esperada.
        else:
            self.ui.requisicao(
                time.time(), addr[0], status, id_req, valor,
                e.last_num_reqs, e.last_total_sum, esperado
            )


class ProcessamentoCliente:
    """Envia uma requisição por vez e aguarda seu ACK, repetindo em caso de timeout."""

    def __init__(self, sock, servidor, ui, sessao, timeout=0.010):
        # Armazena o socket e o endereço do servidor.
        self.sock = sock
        self.servidor = servidor
        self.ip = servidor[0]
        self.sessao = sessao

        # Armazena a interface e prepara o envio de mensagens.
        self.ui = ui
        self.send = P.make_sender(sock)

        # Define o primeiro ID de requisição e configura o timeout do socket.
        self.proximo_id = 1
        sock.settimeout(timeout)

    def enviar(self, valor):
        """Envia um número e aguarda o ACK correspondente antes de continuar."""

        # Define o ID e monta o pacote da requisição.
        id_req = self.proximo_id
        pkt = P.pack_requisicao(self.sessao, id_req, valor)

        # Guarda a função usada para receber respostas do servidor.
        recv = self.sock.recvfrom

        # Envia a requisição inicial.
        self.send(pkt, self.servidor)
        log(f"Pacote {pkt} enviado ao servidor", prefix="TRACE")

        # Aguarda uma resposta válida ou reenvia a requisição após timeout.
        while True:
            try:
                # Aguarda a resposta do servidor.
                data, addr = recv(64)

            except socket.timeout:
                # Registra o timeout e reenvia a mesma requisição.
                self.ui.timeout(self.ip, id_req, valor)
                self.send(pkt, self.servidor)
                log(f"Timeout, reenvio do pacote")
                continue

            # Decodifica a mensagem recebida.
            msg = P.unpack(data)

            # Ignora mensagens inválidas, não ACKs ou respostas de outro endereço.
            if msg is None or msg[0] != P.MSG_ACK or addr != self.servidor:
                log(f"Mensagem inválida: {msg}", prefix="WARNG")
                continue

            # Extrai os dados da confirmação recebida.
            _, sessao_ack, id_ack, num_reqs, total_sum = msg

            # Um ACK de outra execução não confirma requisições desta sessão.
            if sessao_ack != self.sessao:
                log(f"ACK de outra sessão ({sessao_ack}) ignorado", prefix="WARNG")
                continue

            # Finaliza o envio quando recebe o ACK da requisição atual.
            if id_ack == id_req:
                self.ui.resposta(
                    self.ip, id_req, valor, num_reqs, total_sum
                )

                # Avança para o próximo ID e encerra o método.
                self.proximo_id = id_req + 1
                return

            # Ignora ACKs antigos e registra o evento na interface.
            log(f"id_ack ({id_ack}) != id_req ({id_req})", prefix="WARNG")
            self.ui.ack_antigo(self.ip, id_ack, id_req)

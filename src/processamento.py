"""
processamento.py - Subserviço de Processamento (lado servidor e lado cliente).

Garantia "exatamente uma vez": o servidor só soma a requisição cujo id é
last_req + 1 da sessão do cliente. Duplicatas e mensagens fora de ordem NÃO alteram o
acumulador; apenas recebem um ACK com o último id processado.
"""

import socket
import threading
import time

import protocolo as P
from utils import log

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


TIMEOUT_PADRAO = 0.050


class ProcessamentoCliente:
    """Stop-and-wait com prazo absoluto e redescoberta preservando o pedido."""

    def __init__(self, sock, servidor, ui, sessao, timeout=TIMEOUT_PADRAO,
                 redescobrir=None, max_timeouts=3, relogio=time.monotonic,
                 aviso_novo_frontend=None):
        import math
        if (not math.isfinite(timeout) or timeout <= 0
                or type(max_timeouts) is not int or max_timeouts < 1):
            raise ValueError('Timeout e limite de tentativas devem ser positivos')
        self.sock, self.servidor, self.ui, self.sessao = sock, servidor, ui, sessao
        self.ip = servidor[0]
        self.send = P.make_sender(sock)
        self.proximo_id = 1
        self.timeout = timeout
        self.redescobrir = redescobrir
        self.max_timeouts = max_timeouts
        self.relogio = relogio
        # O codec do cluster fornece o reconhecimento de NOVO_FE, sem reservar
        # aqui um tipo de pacote que pertence ao módulo de protocolo da equipe.
        self.aviso_novo_frontend = aviso_novo_frontend or (lambda data, addr: False)
        self._novo_frontend = threading.Event()
        sock.settimeout(timeout)

    def avisar_novo_frontend(self):
        """Pede redescoberta; o endereço anunciado não confirma uma operação."""
        self._novo_frontend.set()

    def _descobrir(self):
        self._novo_frontend.clear()
        if self.redescobrir is not None:
            log('Redescobrindo frontend; sessão e requisição serão preservadas')
            anterior = self.servidor
            self.servidor = self.redescobrir()
            self.ip = self.servidor[0]
            if anterior != self.servidor:
                self.ui.novo_frontend(anterior, self.servidor)
        self.sock.settimeout(self.timeout)

    def _enviar(self, pacote):
        try:
            self.send(pacote, self.servidor)
            log(f'Pacote enviado ao frontend {self.servidor}', prefix='TRACE')
        except (ConnectionResetError, ConnectionRefusedError):
            # ICMP de porta fechada não deve encerrar o cliente durante failover.
            pass

    def enviar(self, valor):
        id_req = self.proximo_id
        pacote = P.pack_requisicao(self.sessao, id_req, valor)
        if self._novo_frontend.is_set():
            self._descobrir()
        self._enviar(pacote)
        prazo = self.relogio() + self.timeout
        timeouts = 0
        while True:
            if self._novo_frontend.is_set():
                self._descobrir()
                self._enviar(pacote)
                prazo = self.relogio() + self.timeout
                timeouts = 0
            restante = prazo - self.relogio()
            try:
                if restante <= 0:
                    raise socket.timeout()
                self.sock.settimeout(restante)
                data, addr = self.sock.recvfrom(65535)
            except (socket.timeout, ConnectionResetError, ConnectionRefusedError):
                self.ui.timeout(self.ip, id_req, valor)
                timeouts += 1
                if timeouts >= self.max_timeouts and self.redescobrir is not None:
                    self._descobrir()
                    timeouts = 0
                self._enviar(pacote)
                prazo = self.relogio() + self.timeout
                continue
            if self.aviso_novo_frontend(data, addr):
                self.avisar_novo_frontend()
                continue
            msg = P.unpack(data)
            if msg is None or msg[0] != P.MSG_ACK or addr != self.servidor:
                log('Resposta inválida ou de outro endereço ignorada', prefix='WARNG')
                continue
            _, sessao_ack, id_ack, num_reqs, total_sum = msg
            if sessao_ack != self.sessao:
                log('ACK de outra sessão ignorado', prefix='WARNG')
                continue
            if id_ack == id_req:
                self.ui.resposta(self.ip, id_req, valor, num_reqs, total_sum)
                self.proximo_id += 1
                self.sock.settimeout(self.timeout)
                return
            self.ui.ack_antigo(self.ip, id_ack, id_req)

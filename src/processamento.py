"""
processamento.py - Subserviço de Processamento (lado servidor e lado cliente).

Garantia "exatamente uma vez": o servidor só soma a requisição cujo id é
last_req + 1 do cliente. Duplicatas e mensagens fora de ordem NÃO alteram o
acumulador; apenas recebem um ACK com o último id processado.
"""
import socket
import threading
import time

import protocolo as P

STATUS_ERRO, STATUS_NOVA, STATUS_DUP, STATUS_FORA_ORDEM = -1, 0, 1, 2


class EntradaCliente:
    """Uma linha da Tabela 1 (+ last_value, usado para reexibir duplicatas)."""
    __slots__ = ('last_req', 'last_num_reqs', 'last_total_sum', 'last_value')

    def __init__(self):
        self.last_req = 0
        self.last_num_reqs = 0
        self.last_total_sum = 0
        self.last_value = 0


class EstadoServidor:
    """
    Tabela de clientes (Tabela 1) + soma agregada (Tabela 2), somente em memória.
    Todo acesso é feito sob self.lock, o que mantém as tabelas consistentes
    mesmo que na Etapa 2 passem a existir outras threads (replicação etc.).
    Clientes são indexados por (ip, porta de origem) para permitir vários
    clientes na mesma máquina; na tela só o IP é exibido.
    """

    def __init__(self):
        self.lock = threading.Lock()
        self.clientes = {}
        self.num_reqs = 0
        self.total_sum = 0

    def registrar(self, addr):
        with self.lock:
            if addr not in self.clientes:       # retransmissão de DESCOBERTA não zera
                self.clientes[addr] = EntradaCliente()

    def processar(self, addr, id_req, valor):
        """Devolve (status, entrada, esperado). Seção crítica única e curta."""
        with self.lock:
            e = self.clientes.get(addr)
            if e is None:                       # cliente sem descoberta prévia
                return STATUS_ERRO
            esperado = e.last_req + 1
            if id_req == esperado:
                self.num_reqs += 1
                self.total_sum = (self.total_sum + valor) & P.MASK64
                e.last_req = id_req
                e.last_value = valor
                e.last_num_reqs = self.num_reqs
                e.last_total_sum = self.total_sum
                return STATUS_NOVA, e, esperado
            if id_req < esperado:
                return STATUS_DUP, e, esperado
            # não deve ocorrer pois clientes mandam mensagens em ordem
            return STATUS_FORA_ORDEM, e, esperado  


class ProcessamentoServidor:
    def __init__(self, estado, sock, ui):
        self.estado = estado
        self.send = P.make_sender(sock)
        self.ui = ui

    def tratar(self, addr, id_req, valor):
        status, e, esperado = self.estado.processar(addr, id_req, valor)
        # ACK sempre carrega o último id processado e a soma enviada a esse cliente
        self.send(P.pack_ack(e.last_req, e.last_num_reqs, e.last_total_sum), addr)
        if status == STATUS_NOVA:
            self.ui.requisicao(time.time(), addr[0], status, id_req, valor,
                               e.last_num_reqs, e.last_total_sum)
        elif status == STATUS_DUP:      # reexibe a última mensagem do cliente
            self.ui.requisicao(time.time(), addr[0], status, e.last_req, e.last_value,
                               e.last_num_reqs, e.last_total_sum)
        else:
            self.ui.requisicao(time.time(), addr[0], status, id_req, valor,
                               e.last_num_reqs, e.last_total_sum, esperado)


class ProcessamentoCliente:
    """Stop-and-wait: uma requisição por vez, reenvio em caso de timeout."""

    def __init__(self, sock, servidor, ui, timeout=0.010):
        self.sock = sock
        self.servidor = servidor
        self.ip = servidor[0]
        self.ui = ui
        self.send = P.make_sender(sock)
        self.proximo_id = 1
        sock.settimeout(timeout)

    def enviar(self, valor):
        """Envia 'valor' e só retorna quando o ACK correspondente chegar."""
        id_req = self.proximo_id
        pkt = P.pack_requisicao(id_req, valor)
        recv = self.sock.recvfrom
        self.send(pkt, self.servidor)
        while True:
            try:
                data, addr = recv(64)
            except socket.timeout:
                self.ui.timeout(self.ip, id_req, valor)
                self.send(pkt, self.servidor)
                continue
            msg = P.unpack(data)
            if msg is None or msg[0] != P.MSG_ACK or addr != self.servidor:
                # self.ui.invalid_data(self.ip, id_req, valor)
                continue
            _, id_ack, num_reqs, total_sum = msg
            if id_ack == id_req:
                self.ui.resposta(self.ip, id_req, valor, num_reqs, total_sum)
                self.proximo_id = id_req + 1
                return
            # ACK de tentativa anterior (id menor): ignora; o timeout cuida do resto
            self.ui.ack_antigo(self.ip, id_ack, id_req)

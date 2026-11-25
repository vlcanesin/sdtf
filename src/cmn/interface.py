"""
interface.py - Subserviço de Interface.

Toda a saída em tela passa por uma thread de escrita dedicada, alimentada por
uma fila (SimpleQueue, thread-safe). Assim, a thread de rede nunca bloqueia
esperando o terminal e a escrita é feita em lotes (um write+flush por lote).
"""

import queue
import sys
import threading
import time


class _Escritor:
    """Gerencia uma thread dedicada à escrita de mensagens no terminal."""

    def __init__(self, out=None, nome='escritor'):
        # Define a saída e cria a fila de mensagens.
        self._out = out or sys.stdout
        self._q = queue.SimpleQueue()

        # Cria a thread responsável por escrever as mensagens.
        self._t = threading.Thread(target=self._run, name=nome)

        # Armazena o último segundo formatado para evitar conversões repetidas.
        self._seg = -1
        self._seg_str = ''

    def start(self):
        """Inicia a thread de escrita."""

        self._t.start()

    def stop(self):
        """Sinaliza o encerramento e aguarda a fila ser processada."""

        # Insere um marcador de encerramento na fila.
        self._q.put(None)

        # Aguarda a thread terminar de escrever as mensagens pendentes.
        self._t.join()

    def emit(self, ts, texto):
        """Adiciona uma mensagem à fila para ser exibida posteriormente."""

        # Enfileira o horário e o texto sem escrever diretamente no terminal.
        self._q.put((ts, texto))

    def _stamp(self, ts):
        """Formata o horário da mensagem, reutilizando o resultado por segundo."""

        # Converte o timestamp para segundos inteiros.
        seg = int(ts)

        # Atualiza o horário formatado somente quando o segundo muda.
        if seg != self._seg:
            self._seg = seg
            self._seg_str = time.strftime(
                '%Y-%m-%d %H:%M:%S',
                time.localtime(seg)
            )

        # Retorna o horário formatado.
        return self._seg_str

    def _run(self):
        """Consome a fila e escreve as mensagens no terminal em lotes."""

        # Guarda referências aos métodos da fila para reutilizá-los.
        q = self._q
        get, get_nowait = q.get, q.get_nowait

        # Controla o encerramento da thread.
        done = False

        # Continua processando até receber o marcador de encerramento.
        while not done:
            # Aguarda a chegada de pelo menos uma mensagem.
            item = get()

            # Prepara um lote de mensagens para escrita.
            lote = []

            # Agrupa mensagens disponíveis na fila.
            while True:
                # Identifica o marcador de encerramento.
                if item is None:
                    done = True
                    break

                # Adiciona o horário e o texto formatados ao lote.
                lote.append(f'{self._stamp(item[0])} {item[1]}')

                # Limita cada lote a 5.000 mensagens.
                if len(lote) >= 5000:
                    break

                try:
                    # Tenta obter outra mensagem sem bloquear.
                    item = get_nowait()
                except queue.Empty:
                    # Finaliza o lote quando a fila fica vazia.
                    break

            # Escreve o lote quando há mensagens acumuladas.
            if lote:
                try:
                    # Escreve todas as mensagens em uma única operação.
                    self._out.write('\n'.join(lote) + '\n')

                    # Garante que a saída seja enviada ao terminal.
                    self._out.flush()

                except BrokenPipeError:
                    # Encerra a thread se a saída não estiver mais disponível.
                    return


class InterfaceServidor(_Escritor):
    """Exibe o estado e as requisições processadas pelo servidor."""

    def __init__(self, out=None):
        # Inicializa o escritor com o nome da thread do servidor.
        super().__init__(out, 'ui-servidor')

    def inicio(self):
        """Exibe os valores iniciais dos contadores do servidor."""

        # Registra a quantidade inicial de requisições e a soma total.
        self.emit(time.time(), 'num_reqs 0 total_sum 0')

    def requisicao(self, ts, ip, status, id_req, valor, num_reqs, total_sum, esperado=0):
        """Exibe uma requisição nova, duplicada ou recebida fora de ordem."""

        # Define a identificação exibida conforme o status da requisição.
        if status == 0:
            tag = ''
        elif status == 1:
            tag = 'DUP!! '
        else:
            tag = f'OUT_OF_ORDER!! expected {esperado} '

        # Enfileira os dados da requisição e os totais atualizados.
        self.emit(
            ts,
            f'client {ip} {tag}id_req {id_req} value {valor} '
            f'num_reqs {num_reqs} total_sum {total_sum}'
        )


class InterfaceCliente(_Escritor):
    """Exibe mensagens de descoberta, respostas, erros e timeouts do cliente."""

    def __init__(self, out=None):
        # Inicializa o escritor com o nome da thread do cliente.
        super().__init__(out, 'ui-cliente')

    def servidor_encontrado(self, ip):
        """Exibe o endereço IP do servidor encontrado."""

        # Registra o endereço do servidor na saída.
        self.emit(time.time(), f'server_addr {ip}')

    def resposta(self, ip, id_req, valor, num_reqs, total_sum):
        """Exibe a confirmação de uma requisição processada."""

        # Registra o valor enviado e os totais informados pelo servidor.
        self.emit(
            time.time(),
            f'server {ip} id_req {id_req} value {valor} '
            f'num_reqs {num_reqs} total_sum {total_sum}'
        )

    def timeout(self, ip, id_req, valor):
        """Exibe um timeout que provocou o reenvio de uma requisição."""

        # Registra a tentativa de reenvio após o tempo limite.
        self.emit(
            time.time(),
            f'server {ip} id_req {id_req} value {valor} TIMEOUT!! resending'
        )

    def ack_antigo(self, ip, id_ack, id_esperado):
        """Exibe um ACK antigo que foi ignorado pelo cliente."""

        # Informa o ID recebido e o ID da requisição aguardada.
        self.emit(
            time.time(),
            f'server {ip} DUP_ACK!! ignored id_ack {id_ack} '
            f'(waiting id_req {id_esperado})'
        )

    def novo_frontend(self, anterior, novo):
        self.emit(time.time(), f'NOVO_FE anterior={anterior} atual={novo}')

    def erro(self, texto):
        """Exibe uma mensagem de erro na interface do cliente."""

        # Enfileira o erro para exibição no terminal.
        self.emit(time.time(), f'ERROR {texto}')


class InterfaceFE(InterfaceServidor):
    """Eventos obrigatórios do frontend, independentes dos logs de debug."""

    def evento(self, nome, **dados):
        campos = ' '.join(f'{chave}={valor}' for chave, valor in dados.items())
        self.emit(time.time(), f'FE {nome} {campos}'.rstrip())


class InterfaceRM(InterfaceServidor):
    def evento(self, nome, **dados):
        campos = ' '.join(f'{chave}={valor}' for chave, valor in dados.items())
        self.emit(time.time(), f'RM {nome} {campos}'.rstrip())

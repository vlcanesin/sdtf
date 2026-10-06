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
    def __init__(self, out=None, nome='escritor'):
        self._out = out or sys.stdout
        self._q = queue.SimpleQueue()
        self._t = threading.Thread(target=self._run, name=nome)
        self._seg = -1
        self._seg_str = ''

    def start(self):
        self._t.start()

    def stop(self):
        """Sinaliza fim e espera esvaziar a fila (nada é perdido)."""
        self._q.put(None)
        self._t.join()

    def emit(self, ts, texto):
        self._q.put((ts, texto))

    def _stamp(self, ts):
        seg = int(ts)
        if seg != self._seg:                      # cache: 1 strftime por segundo
            self._seg = seg
            self._seg_str = time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(seg))
        return self._seg_str

    def _run(self):
        q = self._q
        get, get_nowait = q.get, q.get_nowait
        done = False
        while not done:
            item = get()
            lote = []
            while True:
                if item is None:
                    done = True
                    break
                lote.append(f'{self._stamp(item[0])} {item[1]}')
                if len(lote) >= 5000:
                    break
                try:
                    item = get_nowait()
                except queue.Empty:
                    break
            if lote:
                try:
                    self._out.write('\n'.join(lote) + '\n')
                    self._out.flush()
                except BrokenPipeError:
                    return


class InterfaceServidor(_Escritor):
    def __init__(self, out=None):
        super().__init__(out, 'ui-servidor')

    def inicio(self):
        self.emit(time.time(), 'num_reqs 0 total_sum 0')

    def requisicao(self, ts, ip, status, id_req, valor, num_reqs, total_sum, esperado=0):
        """status: 0 = nova, 1 = duplicada, 2 = fora de ordem."""
        if status == 0:
            tag = ''
        elif status == 1:
            tag = 'DUP!! '
        else:
            tag = f'OUT_OF_ORDER!! expected {esperado} '
        self.emit(ts, f'client {ip} {tag}id_req {id_req} value {valor} '
                      f'num_reqs {num_reqs} total_sum {total_sum}')


class InterfaceCliente(_Escritor):
    def __init__(self, out=None):
        super().__init__(out, 'ui-cliente')

    def servidor_encontrado(self, ip):
        self.emit(time.time(), f'server_addr {ip}')

    def resposta(self, ip, id_req, valor, num_reqs, total_sum):
        self.emit(time.time(), f'server {ip} id_req {id_req} value {valor} '
                               f'num_reqs {num_reqs} total_sum {total_sum}')

    def timeout(self, ip, id_req, valor):
        self.emit(time.time(), f'server {ip} id_req {id_req} value {valor} '
                               f'TIMEOUT!! resending')

    def ack_antigo(self, ip, id_ack, id_esperado):
        self.emit(time.time(), f'server {ip} DUP_ACK!! ignored id_ack {id_ack} '
                               f'(waiting id_req {id_esperado})')

    def erro(self, texto):
        self.emit(time.time(), f'ERROR {texto}')

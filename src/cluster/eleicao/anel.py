"""Eleição em anel (Chang-Roberts com lista de ativos).

Usa o canal próprio ``sock`` (unicast) e a visão como topologia. Não conhece
a FSM: ``entrar()`` é chamado quando uma mensagem arrasta o nó para a eleição
e ``ao_eleito(epoca, lider, ids)`` quando ela termina.
"""

import socket
import threading

import src.cmn.protocolo as P
from src.utils import log, id_para_ip
from src.config import parametros_cluster


def membros_da_visao(estado):
    def membros():
        v = estado.visao
        return frozenset(v.servidores) if v else frozenset()
    return membros


def epoca_da_visao(estado):
    return lambda: estado.visao.epoca if estado.visao else 0


class EleicaoAnel:
    """
    Implementa o algoritmo de eleição em anel (Chang & Roberts).
    - Implementa um sistema de timeout para identificar nós que estão inativos.
    - Ao invés de apenas o maior ID ser propagado, todos os IDs são propagados
      para permitir a atualização da topologia.
    - Garante que o eleito é o primeiro a sair, evitando timeouts de heartbeat
      que pudessem ocorrer caso um RM começasse a funcionar antes de um FE.
    """

    def __init__(self, meu_id, sock, porta, membros, epoca_visao, ao_eleito,
                 entrar=None, timeout_ack=None, tentativas=None):
        self.id = meu_id
        self.sock = sock
        self.porta = porta
        self._membros = membros
        self._epoca_visao = epoca_visao
        self._ao_eleito = ao_eleito
        self._entrar = entrar

        config = parametros_cluster()
        self.timeout_ack = timeout_ack if timeout_ack else config.timeout_eleicao_s
        self.tentativas = tentativas if tentativas else config.eleicao_tentativas

        self._lock = threading.RLock()
        self._parar = threading.Event()
        self._acks = {}                 # (fase, epoca, iniciador, remetente) -> Event
        self._epoca = 0                 # época da eleição corrente
        self._concluida = 0             # última época concluída
        self.ativa = False
        self.terminou = threading.Event()
        self.resultado = None           # (epoca, lider, ids)

    # ------------------------------------------------------------------
    def parar(self):
        self._parar.set()

    def _base(self):
        return max(self._epoca_visao(), self._concluida)

    def _endereco(self, i):
        return (id_para_ip(i), self.porta)

    # ------------------------------------------------------------------
    def iniciar(self, entrar=True, reiniciar=False):
        """Inicia uma eleição. Bloqueia até o primeiro sucessor confirmar.

        entrar=False: a FSM já está em eleição (não chama o gancho).
        reiniciar=True: reabre a eleição com época maior (coordenador não veio).
        """
        with self._lock:
            if self.ativa and not reiniciar:
                return False
            ja_ativa = self.ativa
            self.ativa = True
            self._epoca = max(self._epoca, self._base()) + 1
            epoca = self._epoca
            self.terminou.clear()
        if not ja_ativa and entrar and self._entrar:
            self._entrar()
        log(f"[ANEL] iniciando eleição época {epoca}", prefix="TRACE")
        pkt = P.pack_anel_eleicao(epoca, self.id, [self.id])
        if self._enviar(P.ANEL_ELEICAO, epoca, self.id, pkt) is None:
            log("[ANEL] sem sucessor vivo: elejo a mim mesmo", prefix="TRACE")
            self._decidir(epoca, self.id, (self.id,))
            self._concluir(epoca, self.id, (self.id,))
        return True

    # ------------------------------------------------------------------
    def _enviar(self, fase, epoca, iniciador, pkt):
        """Entrega ao primeiro sucessor que confirmar; devolve seu ID ou None."""
        anel = sorted(self._membros() | {self.id})
        i = anel.index(self.id)
        for cand in anel[i + 1:] + anel[:i]:
            if self._parar.is_set():
                return None
            chave = (fase, epoca, iniciador, cand)
            ev = threading.Event()
            with self._lock:
                self._acks[chave] = ev
            try:
                for _ in range(self.tentativas):
                    try:
                        self.sock.sendto(pkt, self._endereco(cand))
                    except OSError as exc:
                        log(f"[ANEL] erro ao enviar a {id_para_ip(cand)}: {exc}", prefix="WARNG")
                        break
                    if ev.wait(self.timeout_ack):
                        return cand
            finally:
                with self._lock:
                    self._acks.pop(chave, None)
            log(f"[ANEL] {id_para_ip(cand)} não confirmou; pulando", prefix="WARNG")
        return None

    # ------------------------------------------------------------------
    def escutar(self):
        """Thread permanente do nó: lê o socket do anel."""
        self.sock.settimeout(0.2)
        while not self._parar.is_set():
            try:
                data, addr = self.sock.recvfrom(2048)
            except socket.timeout:
                continue
            except (ConnectionResetError, ConnectionRefusedError):
                continue
            except OSError:
                break
            msg = P.unpack(data)
            if not msg:
                continue
            if msg[0] == P.MSG_ANEL_ACK:
                _, fase, epoca, ini, rem = msg
                with self._lock:
                    ev = self._acks.get((fase, epoca, ini, rem))
                if ev:
                    ev.set()
            elif msg[0] == P.MSG_ANEL:
                _, fase, epoca, ini, lider, ids = msg
                try:   # confirma sempre, mesmo o que será ignorado
                    self.sock.sendto(P.pack_anel_ack(fase, epoca, ini, self.id), addr)
                except OSError:
                    pass
                # O repasse espera ACKs: não pode bloquear esta thread.
                threading.Thread(target=self._tratar, daemon=True,
                                 args=(fase, epoca, ini, lider, ids)).start()

    def _tratar(self, fase, epoca, iniciador, lider, ids):
        if fase == P.ANEL_ELEICAO:
            self._tratar_eleicao(epoca, iniciador, tuple(ids))
        else:
            self._tratar_coordenador(epoca, iniciador, lider, tuple(ids))

    # ------------------------------------------------------------------
    def _tratar_eleicao(self, epoca, iniciador, ids):
        entrar = False
        with self._lock:
            if epoca <= self._base() or (self.ativa and epoca < self._epoca):
                return
            self._epoca = epoca
            if not self.ativa:
                self.ativa, entrar = True, True
                self.terminou.clear()
        if entrar and self._entrar:
            log("[ANEL] mensagem de eleição recebida: entrando na eleição", prefix="TRACE")
            self._entrar()

        ids = tuple(sorted(set(ids)))
        lider = max(ids)

        if lider == self.id:             # a volta completa terminou e parou no líder
            if self._decidir(epoca, lider, ids):
                self._enviar(P.ANEL_COORDENADOR, epoca, self.id,
                             P.pack_anel_coordenador(epoca, self.id, lider, ids))
                self._concluir(epoca, lider, ids)

        else:
            if self.id not in ids:
                ids += (self.id,)
            self._enviar(P.ANEL_ELEICAO, epoca, iniciador,
                         P.pack_anel_eleicao(epoca, iniciador, ids))

    def _tratar_coordenador(self, epoca, iniciador, lider, ids):
        if epoca <= self._epoca_visao():
            return
        if not self._decidir(epoca, lider, ids):   # duplicata: já concluído
            return
        if lider != self.id:
            self._enviar(P.ANEL_COORDENADOR, epoca, iniciador,
                         P.pack_anel_coordenador(epoca, iniciador, lider, ids))
        self._concluir(epoca, lider, ids)

    def _decidir(self, epoca, lider, ids):
        """Marca a época como decidida. True só na primeira vez; sem efeitos externos."""
        with self._lock:
            if epoca <= self._concluida:
                return False
            self._concluida = epoca
            self.resultado = (epoca, lider, frozenset(ids))
            return True

    def _concluir(self, epoca, lider, ids):
        """Última ação da eleição: libera o estado e avisa a FSM."""
        with self._lock:
            self.ativa = False
            self.terminou.set()
        log(f"[ANEL] época {epoca}: líder={id_para_ip(lider)} "
            f"ativos={[id_para_ip(i) for i in sorted(ids)]}", prefix="TRACE")
        self._ao_eleito(epoca, lider, tuple(ids))

    def __str__(self):
        return "".join((
            f"EleicaoAnel(ativa={self.ativa}, resultado={self.resultado}, ",
            f"_membros={self._membros()}, _acks={self._acks}, _epoca={self._epoca},)"
        ))

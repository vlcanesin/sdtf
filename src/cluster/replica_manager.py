"""Replicação ativa: uma thread por operação, aplicação na ordem global."""

from dataclasses import replace
import threading
import time
from uuid import UUID

from src.cluster.estado import EstadoServidor, ResultadoCliente
from src.cluster.frontend import Operacao, RespostaReplica, _endereco, _inteiro
from src.config import parametros_cluster
from src.cmn.protocolo import MASK64
from src.utils import ip_para_id


class ReplicaManager:
    def __init__(self, identidade, estado, transporte, interface, config=None,
                 relogio=time.monotonic):
        self.id = identidade
        self.estado = estado
        self.transporte = transporte
        self.ui = interface
        self.config = config or parametros_cluster()
        self.relogio = relogio
        self.ativo = False
        self.pendentes = {}
        self.erros = []
        self._threads = set()
        self._cond = threading.Condition(estado.lock)
        self._emissao = threading.RLock()
        self._ciclo = threading.Lock()
        self._lacuna = None
        self._prazo_nack = None
        self._descartada = 0

    def ativar(self):
        with self._ciclo, self._cond:
            v = self.estado.visao
            if self.ativo or self._threads:
                raise RuntimeError('Suspenda o RM antes de ativar')
            if v is None or self.id not in v.replicas:
                raise ValueError('Servidor não pertence às réplicas ativas')
            self.ativo = True
        self.ui.evento('ativado', replica=self.id)

    def suspender(self):
        with self._ciclo:
            with self._emissao, self._cond:
                self.ativo = False
                threads = tuple(self._threads)
                self._cond.notify_all()
            for thread in threads:
                thread.join()
            with self._cond:
                self.pendentes.clear()
                self._lacuna = self._prazo_nack = None
                self._descartada = 0

    def _resposta(self, op):
        r = self.estado.resultado(op.chave)
        if (r.num_reqs, r.id_req, r.valor) == (op.seq, op.id_req, op.valor):
            v = self.estado.visao
            return RespostaReplica(v.epoca, v.visao, op.seq, self.id,
                                  r.num_reqs, r.total_sum)
        return None

    def receber_operacao(self, op, origem):
        if (not isinstance(op, Operacao) or not _endereco(origem)
                or not _endereco(op.cliente)
                or not isinstance(op.sessao, UUID)
                or not all(_inteiro(x, 1) for x in (op.seq, op.id_req, op.valor))):
            return 'invalida'
        with self._emissao:
            with self._cond:
                v = self.estado.visao
                if not self.ativo or v is None or self.id not in v.replicas:
                    return 'inativo'
                if (ip_para_id(origem[0]) != v.frontend
                        or origem != self.estado.endereco_fe
                        or (op.epoca, op.visao) != (v.epoca, v.visao)):
                    return 'invalida'
                if op.seq <= self.estado.num_reqs:
                    resposta = self._resposta(op)
                    if resposta is None:
                        return 'antiga'
                else:
                    anterior = self.pendentes.get(op.seq)
                    if anterior is not None:
                        return ('pendente' if replace(anterior, visao=op.visao) == op
                                else 'conflito')
                    if (op.seq != self.estado.num_reqs + 1
                            and sum(s > self.estado.num_reqs + 1 for s in self.pendentes)
                            >= self.config.rm_max_pendentes):
                        self._descartada = max(self._descartada, op.seq)
                        self._atualizar_lacuna()
                        return 'cheio'
                    self.pendentes[op.seq] = op
                    thread = threading.Thread(target=self._executar, args=(op, origem),
                                              name=f'rm-req-{op.seq}')
                    self._threads.add(thread)
                    try:
                        thread.start()
                    except RuntimeError:
                        self._threads.remove(thread)
                        del self.pendentes[op.seq]
                        raise
                    self._atualizar_lacuna()
                    return 'nova'
            self._enviar_resposta(resposta, origem)
            return 'duplicada'

    def _executar(self, op, origem):
        try:
            self.ui.evento('recebida', seq=op.seq, id_req=op.id_req)
            with self._cond:
                self._cond.wait_for(lambda: not self.ativo
                                    or op.seq <= self.estado.num_reqs + 1)
            with self._emissao:
                with self._cond:
                    if not self.ativo:
                        return
                    if op.seq == self.estado.num_reqs + 1:
                        anterior = self.estado.resultado(op.chave)
                        if op.id_req != anterior.id_req + 1:
                            raise ValueError('Pedido fora da ordem da sessão')
                        soma = (self.estado.total_sum + op.valor) & MASK64
                        r = ResultadoCliente(op.id_req, op.valor, op.seq, soma)
                        self.estado.confirmar(op.chave, r)
                    resposta = self._resposta(op)
                    self._atualizar_lacuna()
                    self._cond.notify_all()
                if resposta is not None:
                    self._enviar_resposta(resposta, origem)
                    self.ui.evento('aplicada', seq=op.seq, total_sum=resposta.total_sum)
        except Exception as exc:
            with self._cond:
                self.erros.append(exc)
                self.ativo = False
                self._cond.notify_all()
            self.ui.evento('erro_fatal', seq=op.seq, erro=str(exc))
        finally:
            with self._cond:
                self.pendentes.pop(op.seq, None)
                self._threads.discard(threading.current_thread())
                self._atualizar_lacuna()
                self._cond.notify_all()

    def _enviar_resposta(self, resposta, origem):
        try:
            self.transporte.enviar_resposta(resposta, origem)
        except OSError as exc:
            self.ui.evento('erro_envio', seq=resposta.seq, erro=str(exc))

    def _atualizar_lacuna(self):
        proxima = self.estado.num_reqs + 1
        falta = (proxima not in self.pendentes and
                 (any(s > proxima for s in self.pendentes) or self._descartada >= proxima))
        if not falta:
            self._lacuna = self._prazo_nack = None
        elif self._lacuna != proxima:
            self._lacuna = proxima
            self._prazo_nack = self.relogio() + self.config.nack_espera_s

    def verificar_lacuna(self):
        """Chamado pelo receptor; não cria uma thread de temporização por pedido."""
        with self._emissao:
            with self._cond:
                if (not self.ativo or self._prazo_nack is None
                        or self.relogio() < self._prazo_nack):
                    return False
                self._prazo_nack = self.relogio() + self.config.nack_espera_s
                v, seq = self.estado.visao, self.estado.num_reqs
                destino = self.estado.endereco_fe
            try:
                self.transporte.enviar_nack(self.id, seq, v.epoca, v.visao, destino)
                self.ui.evento('lacuna', seq=seq + 1)
                return True
            except OSError as exc:
                self.ui.evento('erro_envio', erro=str(exc))
                return False

    def instalar_estado(self, versao, recuperado):
        # Valida mesmo quando o RM estiver à frente do prefixo recebido.
        EstadoServidor().instalar(recuperado)
        with self._emissao, self._cond:
            if not self.estado.instalar_estado(versao, recuperado):
                return False
            self._atualizar_lacuna()
            self._cond.notify_all()
            return True

    def atualizar_topologia(self, visao, origem):
        if ip_para_id(origem[0]) != visao.frontend:
            return False
        with self._cond:
            anterior = self.estado.visao
            # Rejeitar uma visão antiga ou conflitante não pode parar o serviço.
            if (anterior is not None and
                    (visao.epoca, visao.visao) <= (anterior.epoca, anterior.visao)):
                return self.estado.instalar_visao(visao, origem)
        if (anterior is None or visao.epoca > anterior.epoca
                or self.id not in visao.replicas):
            self.suspender()
        with self._emissao, self._cond:
            return self.estado.instalar_visao(visao, origem)

"""Coordena sockets, descoberta e troca de papéis; a soma pertence ao RM."""

import ipaddress
import queue
import select
import socket
import threading
import time

from src.cluster.estado import EstadoServidor, EstadoRecuperado, ResultadoCliente
from src.cluster.frontend import Frontend, VisaoCluster, Operacao, ConfigFrontend
from src.cluster.replica_manager import ReplicaManager
from src.cluster.transporte_replica import TransporteReplicaUDP
from src.cluster.transporte_frontend import (
    TransporteFrontendUDP, encaminhar_cliente, encaminhar_cluster,
    enviar_estado_unicast, enviar_operacao_multicast, propagar_por_multicast,
    endereco_ipv4,
)
from src.cluster.eleicao.fsm import FSMEleicao
from src.cluster.eleicao.anel import EleicaoAnel
from src.cluster.eleicao.heartbeat import Heartbeat
from src.cmn.descoberta import DescobertaFrontend
from src.cmn import protocolo as P
from src.config import parametros_cluster, porta_cluster
from src.utils import criar_socket_udp, criar_socket_multicast, ip_local, ip_para_id, id_para_ip


def recuperar_mensagem(msg):
    _, _, _, seq, soma, tabela = msg
    estado = EstadoRecuperado(seq, soma, {k: ResultadoCliente(*r) for k, r in tabela.items()})
    EstadoServidor().instalar(estado)
    return estado


def estados_iguais(a, b):
    # Descobertas de clientes podem criar sessões ainda sem operações no FE.
    def clientes(e):
        return {k: r for k, r in e.clientes.items() if r.id_req}
    return (a.seq, a.total_sum, clientes(a)) == (b.seq, b.total_sum, clientes(b))


class NoCluster:
    def __init__(self, porta, interface_fe, interface_rm, config=None):
        self.config = config or parametros_cluster()
        cfg = self.config
        if not cfg.multicast:
            raise ValueError('A Parte 2 exige SD_MULTICAST=1')
        self.porta = porta_cluster(porta, cfg)
        if self.porta + 2 > 65535:
            raise ValueError('Portas de heartbeat/anel fora do intervalo UDP')
        self.ip = ip_local(cfg.ip_local)
        self.id = ip_para_id(self.ip)
        self.estado = EstadoServidor()
        self.ui = interface_rm
        self.fsm = FSMEleicao()
        # Não há líder conhecido durante a descoberta inicial.
        self.fsm.transicao(inicia_eleicao=True)
        self.conhecidos = {self.id} | {ip_para_id(ip) for ip in cfg.peers}
        self.parar = threading.Event()
        self.erros = []
        self._eventos = queue.SimpleQueue()
        self._threads = []
        self._sockets = []
        self._resultado = None
        self._snapshots = {}
        self._em_eleicao = False
        self._iniciou = False
        self._descoberto = False
        self._estado_recebido = None
        self._topologia_recebida = None
        self._proxima_descoberta = 0
        self._consulta = self._prazo_sync = 0
        self._bootstrap = time.monotonic() + cfg.bootstrap_s
        try:
            # Loopbacks distintos permitem vários nós na mesma máquina.
            ip_clientes = self.ip if ipaddress.IPv4Address(self.ip).is_loopback else ''
            self.clientes = self._udp(porta, ip_clientes)
            self.cluster = self._udp(self.porta, self.ip)
            self.multicast = self._multicast(self.porta)
            self.sock_hb = self._multicast(self.porta + 1)
            self.sock_anel = self._udp(self.porta + 2, self.ip)
        except Exception:
            for sock in self._sockets:
                sock.close()
            raise
        self.enviar = P.make_sender(self.cluster)
        self.grupo = (cfg.multicast_grupo, self.porta)
        transporte = TransporteFrontendUDP(
            self.clientes, enviar_operacao_multicast(self.cluster, self.grupo),
            enviar_estado_unicast(self.cluster, endereco_ipv4(self.porta)),
            propagar_por_multicast(self.cluster, self.grupo))
        self.fe = Frontend(transporte, interface_fe, ConfigFrontend(
            max_pendentes=cfg.fe_max_pendentes, retransmissao=cfg.retransmissao_s,
            timeout_resposta=cfg.fe_resposta_s), estado=self.estado)
        self.rm = ReplicaManager(self.id, self.estado, TransporteReplicaUDP(self.cluster),
                                 interface_rm, cfg)
        self.descoberta = DescobertaFrontend(self.fe)
        self.anel = EleicaoAnel(
            self.id, self.sock_anel, self.porta + 2,
            lambda: frozenset(self.conhecidos) | frozenset(self.estado.servidores),
            lambda: self.estado.visao.epoca if self.estado.visao else 0,
            lambda *r: self._eventos.put(r), entrar=self._pedir_eleicao,
            timeout_ack=cfg.timeout_eleicao_s, tentativas=cfg.eleicao_tentativas)
        self.hb = Heartbeat(
            self.fsm, self.sock_hb, (cfg.multicast_grupo, self.porta + 1),
            cfg.heartbeat_s, cfg.heartbeat_tentativas,
            frontend=lambda: (id_para_ip(self.estado.visao.frontend)
                              if self.estado.visao else None), evento=self.ui.evento)

    def _udp(self, porta, ip):
        sock = criar_socket_udp(porta, ip, broadcast=True, rcvbuf=self.config.rcvbuf)
        # O mesmo socket envia operações multicast e recebe respostas unicast.
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(self.ip))
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, self.config.multicast_ttl)
        self._sockets.append(sock)
        return sock

    def _multicast(self, porta):
        sock = criar_socket_multicast(self.config.multicast_grupo, porta, self.ip,
                                     self.config.multicast_ttl, self.config.rcvbuf)
        self._sockets.append(sock)
        return sock

    def _thread(self, alvo):
        thread = threading.Thread(target=alvo)
        self._threads.append(thread)
        thread.start()

    def _pedir_eleicao(self):
        self.fsm.transicao(inicia_eleicao=True)
        self._eventos.put(None)

    def _suspender(self):
        if self._em_eleicao:
            return
        self.rm.suspender()
        self.fe.suspender()
        self._em_eleicao = True
        self._descoberto = False
        self._estado_recebido = self._topologia_recebida = None
        self._resultado = None
        self._snapshots.clear()
        self.ui.evento('eleicao_iniciada')

    def _eleito(self, resultado):
        epoca, lider, ids = resultado
        if self.estado.visao and epoca <= self.estado.visao.epoca:
            return
        if self._resultado and epoca <= self._resultado[0]:
            return
        self._suspender()
        self._resultado = (epoca, lider, frozenset(ids))
        self._snapshots = {self.id: self.estado.snapshot()}
        self._consulta = 0
        self._prazo_sync = time.monotonic() + self.config.sync_timeout_s
        self.ui.evento('lider_eleito', epoca=epoca, frontend=id_para_ip(lider))

    def _sincronizar(self, agora):
        if self.anel.ativa:
            return
        epoca, lider, ids = self._resultado
        if lider != self.id:
            return
        local = self._snapshots[self.id]
        if ids <= self._snapshots.keys() and all(
                estados_iguais(local, self._snapshots[i]) for i in ids):
            visao = VisaoCluster(epoca, 1, lider, ids - {lider})
            # ativar instala a nova visão; não a instalar antes com a mesma versão.
            self.fe.ativar(visao, local)
            self.fsm.transicao(eleicao_terminou=True, ganhou_eleicao=True)
            self._em_eleicao = False
            self._iniciou = False
            self._resultado = None
            self._descoberto = True
            # Falha de publicação não pode tentar ativar de novo o mesmo FE.
            # RMs ainda não sincronizados repetirão a descoberta.
            for replica in visao.replicas:
                self.fe.preparar_replica(replica)
            self.fe.transporte.propagar_topologia(self.estado.visao)
            return
        if agora >= self._prazo_sync:
            motivo = ('estados_divergentes' if ids <= self._snapshots.keys()
                      else 'respostas_ausentes')
            self.ui.evento('sincronizacao_bloqueada', motivo=motivo)
            self._snapshots = {self.id: self.estado.snapshot()}
            self._prazo_sync = agora + 2 * self.config.sync_timeout_s
            self._consulta = agora + self.config.sync_timeout_s
        if agora >= self._consulta:
            pkt = P.pack_consulta_estado(epoca, lider)
            for replica in ids - {self.id}:
                self.enviar(pkt, (id_para_ip(replica), self.porta))
            self._consulta = agora + self.config.retransmissao_s

    def _receber_consulta(self, msg, origem):
        if (not self._em_eleicao or not self._resultado
                or msg[1:3] != self._resultado[:2]
                or ip_para_id(origem[0]) != msg[2] or origem[1] != self.porta):
            return
        epoca, lider, ids = self._resultado
        visao = VisaoCluster(epoca, 0, lider, ids - {lider})
        self.enviar(P.pack_estado(visao, self.estado.snapshot()), origem)

    def _receber_estado(self, msg, origem):
        if origem[1] != self.porta:
            return
        # Revisão zero identifica exclusivamente respostas à consulta da eleição.
        if msg[2] == 0:
            if (self._em_eleicao and self._resultado
                    and self._resultado[1] == self.id
                    and msg[1] == self._resultado[0]
                    and ip_para_id(origem[0]) in self._resultado[2]):
                self._snapshots[ip_para_id(origem[0])] = recuperar_mensagem(msg)
            return
        if self.fe.visao_atual() is not None:
            return
        if self.anel.ativa or (self._em_eleicao and not self._resultado):
            return
        # Guardar antes da topologia não modifica o estado nem confia na origem.
        if self._resultado and (msg[1] != self._resultado[0]
                               or ip_para_id(origem[0]) != self._resultado[1]):
            return
        atual = self.estado.visao
        if atual and (msg[1:3] < (atual.epoca, atual.visao)
                      or (msg[1] == atual.epoca
                          and ip_para_id(origem[0]) != atual.frontend)):
            return
        self._estado_recebido = (msg[1:3], origem, recuperar_mensagem(msg))
        self._concluir_descoberta()

    def _receber_topologia(self, msg, origem):
        _, epoca, revisao, lider, servidores = msg
        if (origem != (id_para_ip(lider), self.porta)
                or self.fe.visao_atual() is not None):
            return
        if self.anel.ativa or (self._em_eleicao and not self._resultado):
            return
        if self._resultado and (epoca, lider) != self._resultado[:2]:
            return
        visao = VisaoCluster(epoca, revisao, lider, dict(servidores))
        if not self.rm.atualizar_topologia(visao, origem):
            return
        self.conhecidos.update(visao.servidores)
        self._topologia_recebida = ((epoca, revisao), origem)
        if self.id not in visao.replicas:
            self._descoberto = False
        self._concluir_descoberta()

    def _concluir_descoberta(self):
        e, t = self._estado_recebido, self._topologia_recebida
        if not e or not t or e[:2] != t:
            return
        if not self.rm.instalar_estado(e[0], e[2]):
            return
        v = self.estado.visao
        if self.id not in v.replicas:
            return
        if not self.rm.ativo:
            self.rm.ativar()
        self.fsm.transicao(eleicao_terminou=True, ganhou_eleicao=False)
        self._descoberto = True
        self._em_eleicao = False
        self._iniciou = False
        self._resultado = None
        self.ui.evento('sincronizado', seq=self.estado.num_reqs, frontend=v.frontend)

    def receber_cluster(self, dados, origem):
        msg = P.unpack(dados)
        if not msg:
            return
        tipo = msg[0]
        if tipo == P.MSG_DESCOBERTA_FE:
            if origem[1] == self.porta:
                self.conhecidos.add(ip_para_id(origem[0]))
            if self.fsm.estado == FSMEleicao.Estado.FE:
                encaminhar_cluster(self.descoberta, dados, origem)
        elif tipo in (P.MSG_RESPOSTA, P.MSG_NACK):
            if self.fsm.estado == FSMEleicao.Estado.FE and origem[1] == self.porta:
                encaminhar_cluster(self.descoberta, dados, origem)
        elif tipo == P.MSG_OPERACAO:
            if self.fsm.estado == FSMEleicao.Estado.RM and self._descoberto:
                self.rm.receber_operacao(Operacao(*msg[1:]), origem)
        elif tipo in (P.MSG_TOPOLOGIA, P.MSG_DESCOBERTA_FE_ACK):
            self._receber_topologia(msg, origem)
        elif tipo == P.MSG_ESTADO:
            self._receber_estado(msg, origem)
        elif tipo == P.MSG_CONSULTA_ESTADO:
            self._receber_consulta(msg, origem)

    def _passo(self):
        agora = time.monotonic()
        while not self._eventos.empty():
            resultado = self._eventos.get()
            if resultado is None:
                self._suspender()
                self._resultado = None
                self._snapshots.clear()
                self._iniciou = True
            else:
                self._eleito(resultado)
        if self.fsm.estado == FSMEleicao.Estado.ELEICAO:
            if agora >= self._bootstrap or self._resultado or self.anel.ativa:
                self._suspender()
                if not self._resultado and not self.anel.ativa and not self._iniciou:
                    self._iniciou = True
                    self._thread(lambda: self.anel.iniciar(entrar=False))
            if self._resultado:
                self._sincronizar(agora)
        aguardando_fe = self._resultado and self._resultado[1] != self.id
        if (not self._descoberto and (not self._em_eleicao or aguardando_fe)
                and agora >= self._proxima_descoberta):
            self.enviar(P.pack_descoberta_fe(), self.grupo)
            self._proxima_descoberta = agora + self.config.heartbeat_s
        if self.fsm.estado == FSMEleicao.Estado.RM:
            self.rm.verificar_lacuna()

    def run(self):
        self._thread(self.anel.escutar)
        self._thread(self.hb.run)
        try:
            while not self.parar.is_set():
                try:
                    self._passo()
                    prontos, _, _ = select.select(
                        [self.clientes, self.cluster, self.multicast], [], [], 0.005)
                    for sock in prontos:
                        dados, origem = sock.recvfrom(65535)
                        if sock is self.clientes:
                            if self.fsm.estado == FSMEleicao.Estado.FE:
                                encaminhar_cliente(self.fe, dados, origem)
                        else:
                            self.receber_cluster(dados, origem)
                except (ValueError, OSError) as exc:
                    self.ui.evento('mensagem_rejeitada', erro=str(exc))
        except Exception as exc:
            self.erros.append(exc)
            raise
        finally:
            self.encerrar()

    def encerrar(self):
        self.parar.set()
        self.hb.parar()
        self.anel.parar()
        self.rm.suspender()
        self.fe.suspender()
        for thread in self._threads:
            if thread is not threading.current_thread():
                thread.join()
        for sock in self._sockets:
            sock.close()

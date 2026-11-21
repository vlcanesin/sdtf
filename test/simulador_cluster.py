"""Somente testes: modelo de réplica; não é a implementação de Vitor."""
from src.cluster.frontend import EstadoRecuperado, ResultadoCliente, RespostaReplica, MASK64


class ReplicaSimulada:
    def __init__(self, identidade):
        self.id = identidade
        self.seq = self.soma = 0
        self.clientes = {}
        self.pendentes = {}
        self.ativa = True
        self.prefixos = []

    def receber(self, op):
        if not self.ativa:
            return []
        if op.seq <= self.seq:
            r = self.clientes.get(op.chave)
            if r and r.num_reqs == op.seq:
                return [RespostaReplica(op.epoca, op.visao, op.seq, self.id,
                                        r.num_reqs, r.total_sum)]
            return []
        self.pendentes[op.seq] = op
        respostas = []
        while self.seq + 1 in self.pendentes:
            atual = self.pendentes.pop(self.seq + 1)
            anterior = self.clientes.get(atual.chave, ResultadoCliente())
            if atual.id_req != anterior.id_req + 1:
                raise AssertionError('FE resequenciou ou adiantou pedido')
            self.seq += 1
            self.soma = (self.soma + atual.valor) & MASK64
            r = ResultadoCliente(atual.id_req, atual.valor, self.seq, self.soma)
            self.clientes[atual.chave] = r
            self.prefixos.append((self.seq, self.soma))
            respostas.append(RespostaReplica(atual.epoca, atual.visao, atual.seq,
                                            self.id, self.seq, self.soma))
        return respostas

    def snapshot(self):
        return EstadoRecuperado(self.seq, self.soma, dict(self.clientes))

    def recuperar(self, estado):
        self.seq, self.soma = estado.seq, estado.total_sum
        self.clientes = dict(estado.clientes)
        self.pendentes.clear()

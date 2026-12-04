# Comunicação Confiável Inter-processos

Trabalho prático da disciplina INF01085 – Sistemas Distribuídos e Tolerantes a Falhas (UFRGS, 2026/2). O projeto implementa, em Python 3 e usando exclusivamente sockets UDP, um serviço distribuído de soma de números inteiros: vários clientes enviam números ao servidor, que os soma a um acumulador e responde a cada requisição com o resultado parcial.

Na Parte 2, o servidor é um cluster com *frontend* eleito (eleição em anel), réplicas de soma concorrentes, multicast e *heartbeat*.

## Requisitos

Python 3.10 ou superior. Não há dependências externas (somente a biblioteca padrão).

## Como executar

Todos os comandos são executados na raiz do repositório.

**Servidores** (um por terminal; cada nó precisa de um IP distinto, e `SD_PEERS` lista os demais):

```bash
SD_IP_LOCAL=127.0.0.2 SD_PEERS=127.0.0.3 python3 -m src.servidor 4000
SD_IP_LOCAL=127.0.0.3 SD_PEERS=127.0.0.2 python3 -m src.servidor 4000
```

**Cliente** (lê um número inteiro por linha da entrada padrão; `CTRL+C` ou `CTRL+D` encerram):

```bash
python3 -m src.cliente 4000 127.0.0.3
```

Para demonstrar a troca de líder, omita o endereço e use a descoberta por *broadcast* padrão (`python3 -m src.cliente 4000`). Com destino fixo, a redescoberta consulta sempre o mesmo endereço.

**Testes automatizados** (com comunicação UDP real):

```bash
python3 -m src.testes.teste_cluster --udp
```

**Parte 1** (servidor único), disponível com a opção `--parte1`:

```bash
python3 -m src.servidor 4000 --parte1
```

Após uma eleição, a retomada exige estados iguais entre os sobreviventes; prefixos divergentes bloqueiam novas somas.

## Documentação

* [`src/README.md`](src/README.md): decisões de projeto, parâmetros de configuração, formato das mensagens, testes e limitações.
* [`relatorio.pdf`](relatorio.pdf): relatório técnico da Parte 2 (arquitetura, eleição, replicação, testes e divisão de responsabilidades).

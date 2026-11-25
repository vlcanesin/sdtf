# Comunicação Confiável Inter-processos

O servidor agora inicia o cluster da Parte 2, com frontend eleito, réplicas de
soma concorrentes, multicast e heartbeat. Consulte [execução, parâmetros e
limitações da recuperação](src/README.md#7-cluster-da-parte-2-frontend-réplicas-e-eleição).

```bash
SD_IP_LOCAL=127.0.0.2 SD_PEERS=127.0.0.3 python3 -m src.servidor 4000
SD_IP_LOCAL=127.0.0.3 SD_PEERS=127.0.0.2 python3 -m src.servidor 4000
python3 -m src.cliente 4000 127.0.0.3
python3 -m src.testes.teste_cluster --udp
```

Execute cada servidor em um terminal. Após eleição, a retomada exige estados
iguais entre os sobreviventes; prefixos divergentes bloqueiam novas somas.

As informações abaixo descrevem a Parte 1, disponível com `--parte1`.

Trabalho prático (Parte 1) da disciplina INF01085 – Sistemas Distribuídos e Tolerantes a Falhas (UFRGS, 2026/2). O projeto implementa, em Python 3 e usando exclusivamente sockets UDP, um serviço distribuído de soma de números inteiros: vários clientes enviam números ao servidor, que os soma a uma variável acumuladora e responde a cada requisição com o resultado parcial.

O serviço funciona em duas fases:

* Fase de _descoberta_: o cliente recém-iniciado envia uma mensagem `DESCOBERTA` em broadcast para descobrir o endereço em que o servidor escuta. O servidor responde em unicast e registra o cliente em sua tabela de participantes.
* Fase de _processamento_: o cliente envia mensagens `REQUISIÇÃO`, uma por vez, contendo um identificador e um número inteiro. O servidor soma o valor ao acumulador e responde com um _ack_ contendo o resultado parcial. O cliente só envia a próxima requisição após receber o ack da anterior; se não receber, reenvia após um timeout.

A implementação inclui uma extensão de sessão: cada execução do cliente gera um UUIDv4, enviado em 16 bytes em todas as mensagens e repetido nas confirmações. O servidor usa `(IP, porta, sessão)` como chave, permitindo reiniciar um cliente no mesmo endereço sem confundir suas requisições com as de uma execução anterior. Consulte [as decisões de projeto e os testes](src/README.md) para detalhes e limitações. Cliente e servidor precisam usar o novo formato juntos.

## Subserviços

* **Descoberta:** identifica o endereço IPv4 do servidor (assume-se o mesmo segmento de rede, com sockets UDP em modo broadcast).
* **Processamento:** servidor recebe as requisições, soma o número ao acumulador e envia as respostas.
* **Interface:** exibe as mensagens de envio/reenvio de requisições e de recebimento de respostas (cliente), e as de recebimento/resultado do processamento (servidor), além de sinalizar mensagens duplicadas ou fora de ordem.

Cada requisição é formada por um identificador (começa em 1 e é incrementado de 1 a cada nova requisição) e um inteiro positivo lido da entrada padrão. O servidor verifica se o identificador recebido é o próximo esperado; se for, processa a requisição e responde. Se for duplicado (já processado) ou maior que o esperado (indicando perda de requisição anterior), o servidor responde com um ACK contendo o último identificador processado. Se o cliente não receber resposta dentro do timeout, reenvia a mensagem (ex: 3 RTTs, 10 ms). **Nenhuma nova requisição é enviada antes do ack da anterior**.

## Implementação do servidor

O servidor mantém duas estruturas **apenas em memória** (a persistência por replicação ficará para a Etapa 2). Os acessos devem ser sincronizados para manter a consistência. Todos os valores de soma devem usar inteiros sem sinal de 64 bits.

**Tabela de clientes** (uma entrada por cliente, criada na descoberta com campos zerados):

| Campo | Descrição |
|---|---|
| `address` | Endereço IP do cliente |
| `last_req` | Identificador da última requisição recebida e processada |
| `last_num_reqs` | Última quantidade de requisições processadas enviada ao cliente |
| `last_total_sum` | Último valor da soma acumulada enviado ao cliente |

**Tabela de soma agregada:**

| Campo | Descrição |
|---|---|
| `num_reqs` | Quantidade de requisições recebidas de todos os clientes |
| `total_sum` | Valor total da soma acumulada |

As informações de ambas as tabelas constam na classe `src.cluster.estado.EstadoServidor`.

**Detecção de mensagens repetidas:** o campo `last_req` permite identificar duplicatas comparando-o com o identificador recebido (`id == last_req + 1` → nova; `id < last_req + 1` → duplicada; `id > last_req + 1` → chegada fora de ordem -- impossível nesta implementação).

## Interface

Ambos os programas são iniciados na raiz do repositório como módulos Python,
recebendo a porta UDP como parâmetro.

### Servidor

```
$ python3 -m src.servidor <porta> --parte1
```

Ao iniciar, exibe data/hora, número de requisições e soma agregada (zerados):

```
<data> <hora> num_reqs 0 total_sum 0
```

A cada requisição recebida:

```
<data> <hora> client <ip_cliente> id_req <id> value <valor> num_reqs <n> total_sum <soma>
```

Em caso de requisição duplicada, **reexibe a última mensagem do cliente** com a marca `DUP!!`:

```
<data> <hora> client <ip_cliente> DUP!! id_req <id> value <valor> num_reqs <n> total_sum <soma>
```

### Cliente

```
$ python3 -m src.cliente <porta>
```

Ao concluir a descoberta, exibe data/hora e o endereço do servidor:

```
<data> <hora> server_addr <ip_servidor>
```

Em seguida, lê números da entrada padrão (um por linha, **sem exibir nenhum prompt**) e envia cada um ao servidor. Ao receber cada resposta, exibe:

```
<data> <hora> server <ip_servidor> id_req <id> value <valor> num_reqs <n> total_sum <soma>
```

Se o ACK de uma requisição não chegar dentro do tempo limite, o cliente retransmite a mesma requisição e exibe:

```
<data> <hora> server <ip_servidor> id_req <id> value <valor> TIMEOUT!! resending
```

Se o cliente receber um ACK cujo `id` seja diferente do da requisição
pendente (por exemplo, um ACK atrasado de uma requisição já confirmada), ele
o ignora e exibe:

```
<data> <hora> server <ip_servidor> DUP_ACK!! ignored id_ack <id_ack> (waiting id_req <id_req>)
```

O cliente usa uma thread para escrever mensagens na tela (e receber mensagens) e outra para ler a entrada do usuário (e enviar mensagens). `CTRL+C` ou `CTRL+D` encerram o processo.

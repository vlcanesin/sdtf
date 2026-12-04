# Serviço Distribuído de Soma sobre UDP

**INF01085 -- Trabalho Prático**

Serviço distribuído de soma de inteiros em Python 3, usando exclusivamente
sockets UDP e sem bibliotecas externas. Testado em Linux. Feito por Antonio de
Pádua, Kamille K. Pimentel, Victor L. R. Canesin e Vitor A. Arguilar.

Vários clientes enviam números a um cluster de servidores, que os soma a um
acumulador de 64 bits e responde a cada requisição com o resultado parcial. O
cluster elege um *frontend* (FE) por um algoritmo em anel; o FE sequencia as
operações e as confirma por quórum, enquanto as réplicas (RMs) mantêm cópias
consistentes do estado. A falha do FE é detectada por *heartbeat*. Para a
arquitetura e os algoritmos em visão geral, consulte o [relatório](../relatorio.pdf).

O serviço funciona em duas fases:

* **Descoberta:** o cliente recém-iniciado envia uma mensagem `DESCOBERTA` em
  broadcast para descobrir o endereço em que o FE escuta. O FE responde em
  unicast e registra o cliente em sua tabela de participantes.
* **Processamento:** o cliente envia mensagens `REQUISICAO`, uma por vez, com um
  identificador e um inteiro. O FE sequencia a operação, as réplicas a aplicam e
  o FE responde com um *ack* contendo o resultado parcial. O cliente só envia a
  próxima requisição após receber o ack da anterior; se não receber, reenvia
  após um timeout.

## 1. Estrutura do projeto

```
.
├── README.md
├── relatorio.pdf
├── src/
│   ├── README.md
│   ├── .env
│   ├── config.py
│   ├── utils.py
│   ├── servidor.py
│   ├── cliente.py
│   ├── cmn/
│   │   ├── protocolo.py
│   │   ├── descoberta.py
│   │   ├── processamento.py
│   │   └── interface.py
│   ├── cluster/
│   │   ├── no.py
│   │   ├── estado.py
│   │   ├── frontend.py
│   │   ├── transporte_frontend.py
│   │   ├── replica_manager.py
│   │   ├── transporte_replica.py
│   │   └── eleicao/
│   │       ├── fsm.py
│   │       ├── heartbeat.py
│   │       └── anel.py
│   └── testes/
│       ├── teste_local.py
│       └── teste_cluster.py
└── test/
    ├── eleicao/
    └── testcases/
```

| Módulo | Responsabilidade |
|---|---|
| `src.servidor` | Ponto de entrada do servidor. Inicia o `NoCluster` por padrão; com `--parte1`, executa o servidor de nó único. |
| `src.cliente` | Coordena a entrada dos números, a descoberta do FE, o envio das requisições e a redescoberta após falhas. |
| `src.config` e `.env` | Leitura, validação e sobrescrita (variáveis `SD_*`) das configurações, parâmetros do cliente e cálculo das portas. |
| `src.utils` | Conversão IP–ID, identificação do IP local, criação de sockets UDP e multicast, e configuração de log. |
| `src.cmn.protocolo` | Tipos, formatos binários e codificação/decodificação das mensagens. Também permite simular perdas de pacotes. |
| `src.cmn.descoberta` | Descoberta do FE pelo cliente por broadcast e descoberta do FE pelas réplicas (instalação de topologia e estado). |
| `src.cmn.processamento` | Processamento de requisições: ACKs, retransmissões e validação no cliente; tratamento do servidor de nó único. |
| `src.cmn.interface` | Saída no terminal por fila e thread de escrita: `InterfaceCliente`, `InterfaceServidor`, `InterfaceFE` e `InterfaceRM`. |
| `src.cluster.no` | `NoCluster`: coordena sockets, descoberta, FSM, FE, RM, heartbeat e anel, e as mudanças de papel. |
| `src.cluster.estado` | `EstadoServidor`: acumulador, tabela de clientes, visão do cluster, snapshot, confirmação e instalação de estado. |
| `src.cluster.frontend` e `transporte_frontend` | Sequenciamento global, envio e retransmissão de operações, consolidação por quórum, gerência de membros e comunicação UDP do FE. |
| `src.cluster.replica_manager` e `transporte_replica` | Processamento concorrente e ordenado das operações nos RMs, buffer, deduplicação, NACK e respostas. |
| `src.cluster.eleicao.fsm` | Máquina de estados RM / ELEICAO / FE. |
| `src.cluster.eleicao.heartbeat` | Envio e monitoramento do heartbeat do FE. |
| `src.cluster.eleicao.anel` | Eleição de líder em anel (variante de Chang-Roberts). |
| `src.testes.teste_cluster` | Executor de testes de FE, RM, coordenação e recuperação, incluindo comunicação UDP real. |
| `src.testes.teste_local` | Teste automatizado do servidor de nó único com vários clientes. |
| `test/` | Testes unitários (`test/`), de eleição (`test/eleicao`) e listas de números para os clientes (`test/testcases`). |

Os arquivos de rascunho na raiz de `src` não são importados pelo cluster. O
teste antigo `test_integracao_cluster.py` também é um rascunho e não integra o
runner oficial.

## 2. Como executar

Execute os comandos na raiz do repositório, usando módulos (`python3 -m src...`).
Se estiver usando um ambiente virtual, ative-o antes.

### 2.1. Servidores

Em três terminais da mesma máquina:

```bash
SD_IP_LOCAL=127.0.0.2 SD_PEERS=127.0.0.3,127.0.0.4 python3 -m src.servidor 4000
SD_IP_LOCAL=127.0.0.3 SD_PEERS=127.0.0.2,127.0.0.4 python3 -m src.servidor 4000
SD_IP_LOCAL=127.0.0.4 SD_PEERS=127.0.0.2,127.0.0.3 python3 -m src.servidor 4000
```

O argumento `4000` é a porta UDP de clientes; as demais portas derivam dela
(seção 4.2). Inicie os nós juntos, antes de enviar pedidos. O anel elege o maior
IPv4 participante; no exemplo, 127.0.0.4.

Em máquinas diferentes, use o IPv4 de cada interface em `SD_IP_LOCAL`.
`SD_PEERS` pode ficar vazio: os nós aprendem participantes pelas mensagens de
descoberta multicast durante o bootstrap. Uma lista explícita também permite
consultar peers que ainda não anunciaram sua presença. Adicionar peers não
significa admiti-los para votar: a descoberta com estado e visão é necessária.

### 2.2. Cliente

```bash
python3 -m src.cliente 4000
```

O cliente localiza o FE por broadcast na porta informada. Para funcionar entre
máquinas diferentes, elas devem ter conectividade de rede adequada, e o tráfego
UDP, de broadcast e de multicast precisa ser permitido pela configuração da rede.

O segundo argumento, opcional, define o endereço usado na descoberta em lugar do
broadcast padrão `255.255.255.255`, o que é útil em testes locais:

```bash
python3 -m src.cliente 4000 127.0.0.4
```

Esse exemplo direcionado não descobre outro IP quando o FE cai. Para demonstrar
a redescoberta automática e a troca de líder, use o broadcast padrão na mesma rede.

Após encontrar o FE, digite um número inteiro positivo por linha e pressione
`Enter`. Cada número é enviado para processamento, e o cliente aguarda a
confirmação antes de enviar o próximo. Para encerrar:

* `Ctrl+D` (Linux/macOS): encerra a entrada e permite processar os números já recebidos.
* `Ctrl+C`: interrompe o cliente.

### 2.3. Entrada redirecionada

Também é possível enviar números a partir de um comando ou arquivo:

```bash
seq 1 1000000 | python3 -m src.cliente 4000
```

### 2.4. Logs

Logs de debug podem ser ativados com `--show_logs`, no cliente e no servidor.
Os eventos obrigatórios de FE e RM (seção 5.10) aparecem mesmo sem essa opção.

### 2.5. Servidor de nó único

O servidor de nó único, sem cluster, continua disponível com `--parte1`:

```bash
python3 -m src.servidor 4000 --parte1
python3 -m src.cliente 4000 127.0.0.1
```

## 3. Testes

### 3.1. Suíte do cluster

```bash
python3 -m src.testes.teste_cluster
python3 -m src.testes.teste_cluster --udp
```

A suíte cobre o RM real com ordenação, duplicatas, buffer cheio, NACK,
snapshots, revisões e suspensão. Também exercita FE e dois RMs reais em memória
com perda e duplicação, além da decisão de recuperação com estados iguais,
divergentes ou respostas ausentes.

Com `--udp`, três processos Linux usam multicast e sockets reais para processar
pedidos simultâneos, perder o FE, eleger outro, repetir um pedido sem somá-lo de
novo e continuar a soma. Outro cenário derruba e reinicia uma réplica. Os testes
de continuidade cobrem ainda o FE isolado, concorrência, ACK perdido, saída do
último RM e retorno à replicação. Os testes de topologia verificam que versões
antigas ou conflitantes não suspendem o RM, e a transferência de estado é
verificada com 25 sessões e rejeição de 26, sem perda de entradas da tabela.

Esses testes não substituem medição de vazão, consumo de threads e calibração
dos tempos na rede do laboratório, nem demonstram recuperação de prefixos
divergentes.

### 3.2. Testes unitários e de eleição

Os testes unitários ficam em `test/`; os testes isolados de eleição (descoberta
do FE, heartbeats e anel) ficam em `test/eleicao`; e `test/testcases` contém
listas de números a serem consumidas pelos clientes.

### 3.3. Teste do servidor de nó único

`teste_local.py` inicia um servidor (com `--parte1`) e vários clientes na mesma
máquina, gera números aleatórios e verifica se a soma registrada pelo servidor
corresponde à soma esperada. Execute-o sem iniciar outro servidor manualmente na
mesma porta.

```bash
python3 -m src.testes.teste_local              # 4 clientes, 500 requisições, sem perda
python3 -m src.testes.teste_local 4 500        # clientes e requisições por cliente
python3 -m src.testes.teste_local 4 500 0.2    # com 20% de perda simulada
```

Ao final, exibe o total de requisições, o tempo, a taxa de requisições por
segundo, as duplicatas registradas e a comparação entre as somas. Retorna código
de saída `0` se o teste passar ou `1` se falhar.

### 3.4. Regressão de sessões

Testes determinísticos (sem rede):

```bash
python3 -m unittest discover -s test -p "test_sessoes.py" -v
```

Para testar o servidor real via UDP em loopback, incluindo o fechamento e a
reabertura de um socket cliente na mesma porta:

```bash
python3 -m unittest discover -s test -p "test_sessoes_udp.py" -v
```

Esses testes verificam isolamento entre sessões, descoberta repetida,
duplicatas atrasadas, ACKs de outra sessão, retransmissões e validação dos
formatos. Os testes UDP precisam de permissão de comunicação local e encerram os
servidores que iniciam.

## 4. Configuração

O cliente e o cluster leem `src/.env` por meio de `config.py`. Valores exportados
no ambiente (`SD_*`) têm precedência. Os comentários do arquivo explicam a
finalidade de cada parâmetro.

### 4.1. Variáveis de ambiente

| Variável | Padrão | Função |
|---|---|---|
| `SD_IP_LOCAL` | -- | IPv4 do nó; define seu ID na eleição. |
| `SD_PEERS` | vazio | Lista de IPs dos demais nós (separados por vírgula). |
| `SD_MULTICAST` | `1` | Obrigatório (`1`) para o cluster. Todos os nós usam o mesmo grupo, porta base e versão do protocolo. |
| `SD_PORTA_CLUSTER_OFFSET` | `1` | Deslocamento das portas do cluster em relação à porta de clientes. |
| `SD_TIMEOUT_MS` | `50` | Tempo de espera do cliente por uma resposta (ms). Após o timeout, a requisição é reenviada. |
| `SD_K_REDISCOVERY` | `3` | Timeouts consecutivos do cliente que provocam nova descoberta, preservando sessão e pedido pendente. |
| `SD_FE_MAX_PENDENTES` | `64` | Operações simultâneas admitidas pelo FE. |
| `SD_RM_MAX_PENDENTES` | `256` | Operações adiantadas no buffer de cada RM. |
| `SD_RETRANSMISSAO_S` | `0.05` | Intervalo de reenvio da mesma operação ou consulta (s). |
| `SD_FE_RESPOSTA_S` | `0.1` | Prazo absoluto por operação para os RMs responderem; ausentes saem da visão. |
| `SD_NACK_ESPERA_S` | `0.02` | Espera e intervalo mínimo entre NACKs. |
| `SD_SYNC_TIMEOUT_S` | `1.0` | Janela de comparação dos snapshots após a eleição. |
| `SD_HEARTBEAT_S` | `0.3` | Intervalo do heartbeat do FE. |
| `SD_TIMEOUT_FE_S` | `1.5` | Tempo sem heartbeat que dispara a eleição (deve ser maior que `SD_HEARTBEAT_S`). |
| `SD_TIMEOUT_ELEICAO_S` | `0.3` | Espera pelo `ANEL_ACK` de cada salto. |
| `SD_ELEICAO_TENTATIVAS` | `2` | Tentativas de envio a cada sucessor antes de ignorá-lo. |
| `SD_LOSS` | `0` | Fração de pacotes descartados artificialmente no envio, para testar a tolerância a perdas. |
| `SD_TIMEOUT_RM_S` | -- | Lida e validada, mas não usada: a falha de réplica é detectada por `SD_FE_RESPOSTA_S`. |
| `SD_LOG_OPS_MAX` | -- | Não controla o buffer de operações adiantadas do RM. |

Exemplo (Linux/macOS):

```bash
SD_TIMEOUT_MS=50 python3 -m src.cliente 4000 127.0.0.1
```

A simulação de perdas é destinada a testes. Sem `SD_LOSS` configurada, o envio
utiliza diretamente o método `sendto` do socket.

### 4.2. Portas e canais

Com a porta de clientes 4000 e a configuração padrão (grupo multicast
224.0.0.1):

| Canal | Porta | Receptor |
|---|---|---|
| Clientes | 4000 | Coordenador do nó; só o FE responde |
| Replicação e descoberta do FE | 4001 | Coordenador: unicast e socket multicast distintos |
| Heartbeat multicast | 4002 | Serviço Heartbeat |
| Anel unicast | 4003 | Serviço EleicaoAnel |

As três últimas portas partem de `porta_clientes + SD_PORTA_CLUSTER_OFFSET`.
Cada socket possui somente um receptor. Operações e topologia são enviadas por
multicast; respostas, NACKs e snapshots usam unicast.

## 5. Arquitetura e funcionamento do cluster

### 5.1. Nó e papéis

Cada servidor é um processo (`NoCluster`, em `cluster/no.py`) com três papéis,
controlados pela máquina de estados `FSMEleicao` (`cluster/eleicao/fsm.py`):
RM (*replica manager*), ELEICAO e FE (*frontend*). Todos os nós iniciam como RM.
O nó eleito torna-se FE e não vota como réplica enquanto mantiver esse papel. A
identidade de cada nó é seu IPv4 convertido em inteiro de 32 bits (`ip_para_id`),
e o maior ID tem precedência na eleição.

FE e RM operam sobre a mesma instância de `EstadoServidor`. Ao detectar a falha
do FE ou receber uma eleição, o nó suspende o serviço anterior. Uma chamada
repetida para entrar em eleição não conclui a eleição implicitamente: a conclusão
exige `eleicao_terminou=True`.

O `NoCluster` mantém cinco sockets (quatro portas): clientes, cluster (unicast),
multicast, `sock_hb` e `sock_anel`. O laço principal atende clientes, cluster
unicast e cluster multicast por `select`; heartbeat e anel têm threads
receptoras próprias.

### 5.2. Ciclo de vida de uma requisição

1. O cliente envia `REQUISICAO` (sessão, id da requisição, valor) ao FE.
2. O FE valida, atribui um número de sequência global `seq` e cria uma thread
   para a operação.
3. O FE envia a `OPERACAO` (época, visão, `seq`, cliente, sessão, id, valor) por
   multicast e a retransmite periodicamente até consolidar o resultado.
4. Cada RM aplica a soma ao acumulador local, respeitando a ordem de `seq`, e
   responde ao FE com `RESPOSTA` (`seq`, número de requisições e soma).
5. O FE agrega as respostas, consolida por quórum e devolve o ACK ao cliente.

### 5.3. Frontend

Para cada requisição nova, o FE:

1. valida os campos e consulta a tabela do cliente: um id já concluído recebe de
   novo o resultado guardado; um id fora de ordem é rejeitado; um mesmo id com
   valor diferente é rejeitado como conflito; e um id igual ao pendente não
   gera nova operação;
2. incrementa o contador global `seq` sob lock e cria a `Operacao`;
3. inicia uma thread para a operação, que envia por multicast e retransmite a
   cada `SD_RETRANSMISSAO_S` até concluir;
4. limita as operações simultâneas a `SD_FE_MAX_PENDENTES` e admite uma
   requisição pendente por sessão.

O FE não vota como réplica. Com RMs ativos, atualiza seu estado quando confirma
os votos. Um NACK de RM à frente do prefixo confirmado também recebe snapshot.

### 5.4. RM concorrente e recuperação de lacunas

`cluster/replica_manager.py` implementa o serviço real. Cada operação nova
admitida possui uma thread. Um dicionário por sequência guarda operações
adiantadas; uma `Condition` sobre o lock do estado permite aguardar a próxima
sequência sem espera ocupada. Somente a atualização do estado é serializada.
Rede e saída em tela ocorrem fora do lock do estado.

O RM valida endereço do FE, época, revisão e participação na visão. Aplica
somente a próxima sequência e o próximo ID da sessão, preservando a soma em 64
bits. Duplicatas pendentes não criam threads; duplicatas aplicadas repetem o
resultado original da sessão. Pedidos antigos já substituídos pelo próximo
resultado da mesma sessão são ignorados. Isso depende do contrato atual: o FE só
admite o próximo pedido da sessão após confirmar o anterior.

Ao faltar uma sequência, o RM aguarda 20 ms antes de enviar NACK, repetindo no
máximo nesse intervalo enquanto a lacuna persistir. O FE responde com o prefixo
confirmado completo, incluindo a deduplicação; não envia um log de operações. O
RM instala esse estado sem regredir um prefixo local mais adiantado e continua
aguardando os reenvios das operações. A instalação desperta os trabalhadores
cobertos pelo snapshot, sem reaplicar suas somas.

O buffer comporta 256 operações adiantadas. Ao atingir o limite, o RM descarta
novas operações adiantadas e solicita recuperação; a próxima sequência esperada
ainda pode entrar para liberar as demais. Não existe histórico geral de
operações no RM.

### 5.5. Quórum e confirmação

O quórum é a maioria das réplicas ativas (`n // 2 + 1`), sem contar o FE. O FE
consolida uma operação quando:

* todas as réplicas da visão responderam ou foram marcadas como divergentes;
* o par (número de requisições, soma) com ao menos o quórum de votos é único; e
* `seq` é o próximo na ordem do seu próprio estado (`seq == num_reqs + 1`).

Só então registra o resultado, envia o ACK ao cliente e exibe a requisição com a
soma. Votos repetidos não contam de novo. Respostas com época ou versão
diferentes da visão atual, de réplicas desconhecidas ou de sequências
inexistentes são descartadas. Votos divergentes não são ausência.

### 5.6. Falha e retorno de réplicas

As réplicas não enviam heartbeat. O FE espera todos os RMs até o prazo
`SD_FE_RESPOSTA_S`; então remove os ausentes da visão, incrementa a versão da
visão, calcula o novo quórum e publica a topologia por multicast. O evento
`falha` aparece na tela e a operação segue com as respostas restantes. A versão
da visão permite ignorar respostas atrasadas de membros já removidos.

Uma réplica nova ou que retorna envia `DESCOBERTA_FE`. O FE envia por unicast o
estado completo e publica a topologia (`preparar_replica`), exibe `ingresso` e a
réplica volta ao conjunto ativo. O RM só se ativa ao receber snapshot e topologia
da mesma versão e origem, em qualquer ordem; se faltar um dos pacotes, repete a
descoberta. Não existe ACK adicional de sincronização. Revisões na mesma época
preservam operações compatíveis no buffer; eleição ou mudança de época suspende e
aguarda os trabalhadores antes de limpar as pendências. Uma topologia antiga ou
conflitante é rejeitada antes de suspender o RM, preservando suas pendências.

Sem RMs ativos, o FE continua respondendo à descoberta, repete ACKs já
confirmados e aplica novas somas e pedidos pendentes localmente, na ordem global,
após publicar a topologia. Preserva a soma em 64 bits e grava o resultado por
sessão antes do ACK, para que uma retransmissão não some novamente. O ingresso de
um RM envia esse estado e faz o FE voltar a exigir votos. A barreira de emissão
impede confirmar uma soma local entre o snapshot de ingresso e a mudança de
visão. Esse modo pressupõe um único FE ativo; não resolve partições de rede nem
perda do último estado em memória.

### 5.7. Heartbeat e detecção de falha

O FE envia `HB_FE` por multicast a cada `SD_HEARTBEAT_S` (0,3 s); os RMs apenas
escutam. Se passar `SD_TIMEOUT_FE_S` (1,5 s, equivalente a cinco heartbeats
perdidos) sem heartbeat do FE vigente, o RM registra `falha_frontend` e a FSM
passa de RM para ELEICAO. O limite é validado para ser maior que o intervalo de
heartbeat, de modo que a perda de um único pacote não dispare eleição. O
heartbeat também é recebido no FE, que valida o líder monitorado e detecta a
presença de outro FE. Cada `HB_FE` leva um token aleatório de 4 bytes: pacotes
com o próprio token (loopback do multicast) são ignorados.

### 5.8. Eleição em anel

A eleição (`cluster/eleicao/anel.py`) segue a variante de Chang-Roberts, na qual
a mensagem carrega a lista dos IDs que já a atravessaram, o que permite ao líder
conhecer o conjunto de nós ativos. O anel é unidirecional e ordenado por ID: o
sucessor é o próximo ID maior, e o maior volta ao menor. Os IDs conhecidos vêm de
`SD_PEERS`, das mensagens de descoberta multicast e da visão instalada.

A mensagem `MSG_ANEL` tem duas fases: `ANEL_ELEICAO` (acumula os IDs ativos) e
`ANEL_COORDENADOR` (carrega o novo líder e a lista de ativos).

* **Início.** O nó que detectou a falha incrementa a época e envia ao sucessor
  uma `ANEL_ELEICAO` com a lista contendo só o seu ID.
* **Circulação.** Cada nó acrescenta o seu ID e repassa ao sucessor. Um nó que
  ainda não estava em eleição é arrastado para ela pela própria mensagem.
* **Decisão.** A mensagem para no nó cujo ID é o maior da lista após uma volta
  completa. Esse nó é o novo líder.
* **Anúncio.** O líder envia `ANEL_COORDENADOR`, que percorre o anel, e conclui
  sua própria eleição em seguida. Essa ordem faz do FE o primeiro servidor
  disponível e evita timeouts de heartbeat durante a eleição.
* **Épocas.** Mensagens de épocas antigas ou já concluídas são descartadas, e
  duplicatas de `ANEL_COORDENADOR` não produzem efeito duas vezes.

Cada salto é confirmado: o destinatário responde `ANEL_ACK` assim que recebe a
mensagem, antes de processá-la. O remetente espera `SD_TIMEOUT_ELEICAO_S` e tenta
`SD_ELEICAO_TENTATIVAS` vezes; se o sucessor não confirmar, ele é ignorado e a
mensagem segue para o próximo nó. Se nenhum responder, o nó elege a si mesmo. O
repasse roda em uma thread por mensagem, pois espera ACKs e não pode bloquear a
thread que lê o socket do anel.

### 5.9. Sincronização do estado após a eleição

Ao fim do anel, todos os nós suspendem FE e RM. O eleito consulta snapshots dos
participantes encontrados pelo anel. A mensagem `CONSULTA_ESTADO` tem tipo 16,
época da eleição e ID do eleito; nenhum tipo anterior foi renumerado. Sua
resposta reutiliza `ESTADO`, com a época consultada e revisão zero, reservada a
essa consulta.

O eleito só ativa o frontend se todos responderem com sequência, soma e tabela de
resultados por sessão iguais. Sessões ainda sem operações são desconsideradas na
comparação. Em seguida, envia estado e visão (época da eleição, versão 1, o
líder como FE e os demais ativos como réplicas) aos RMs. Os demais nós repetem a
descoberta do eleito se algum desses pacotes se perder.

Se faltar resposta ou houver divergência, aparece `sincronizacao_bloqueada`
(motivos `respostas_ausentes` ou `estados_divergentes`), novas somas permanecem
bloqueadas e a consulta é repetida após `SD_SYNC_TIMEOUT_S`. Participantes não
são removidos para forçar igualdade. Não há reconciliação de prefixos diferentes
(seção 9).

### 5.10. Atualização dos clientes

O cliente mantém uma requisição pendente e a retransmite a cada `SD_TIMEOUT_MS`.
Após `SD_K_REDISCOVERY` timeouts consecutivos, refaz a descoberta, preservando
socket, UUID, id e valor do pedido pendente. Se o endereço do FE mudar, exibe
`NOVO_FE anterior=... atual=...`. A deduplicação por sessão no estado replicado
impede que o pedido reenviado seja somado duas vezes. O tipo `MSG_NOVO_FE` existe
no protocolo, mas o aviso não está conectado no cliente principal: a troca de FE
ocorre por timeout e redescoberta.

### 5.11. Transferência de estado

O `ESTADO` usa um único datagrama UDP/IPv4 de até 1.400 bytes
(`MAX_DATAGRAMA_CLUSTER`), comportando 25 sessões acumuladas: 37 bytes de
cabeçalho e 54 por entrada. Com 25 sessões são 1.387 bytes; com 26 seriam 1.441 e
o envio (`pack_estado`) é rejeitado, sem truncar a deduplicação. Não há
fragmentação nem reagrupamento na aplicação; esse limite foi mantido para
simplificar a implementação. Ele restringe a transferência de estado no ingresso,
na recuperação e após a eleição, não a quantidade de pedidos por sessão. Novas
execuções de clientes geram novas sessões, que permanecem na tabela mesmo após o
cliente encerrar; por isso, poucas máquinas também podem atingir o limite.

## 6. Detalhes dos módulos comuns

Esta seção descreve a organização interna dos módulos de `src.cmn` e dos pontos
de entrada, incluindo suas principais funções, classes, threads e mecanismos de
comunicação.

### 6.1. Protocolo (`cmn/protocolo.py`)

O protocolo (importado nos scripts como `P`) define a estrutura das mensagens e
as funções responsáveis por serializar (_pack_) e desserializar (_unpack_) os
dados. São 16 tipos: os quatro originais (`DESCOBERTA`, `DESCOBERTA_ACK`,
`REQUISICAO` e `ACK`) e mensagens de heartbeat, eleição, replicação, estado,
topologia e descoberta do FE. Os formatos dos quatro tipos básicos são:

- `_DESCOBERTA`: contém um byte para diferenciar mensagens de descoberta de ACKs
  de descoberta e um campo de 16 bytes com o identificador de sessão.
- `_REQ`: contém um byte para indicar que a mensagem é uma requisição de um
  cliente, um campo de 16 bytes para identificar a sessão, o id da requisição e
  o valor a ser somado.
- `_ACK`: contém um byte para indicar que a mensagem é um ACK de uma requisição,
  um campo de 16 bytes para identificar a sessão, o id da requisição à qual o
  ACK responde, o número de requisições atendidas até o momento e o valor da soma
  total logo após o processamento da requisição.

O script também define a função `make_sender`, que retorna uma função de envio
com taxa de perdas igual à definida em `SD_LOSS`.

### 6.2. Descoberta (`cmn/descoberta.py`)

O subserviço de descoberta permite que o cliente localize o FE antes de enviar os
números para processamento. A implementação separa o papel ativo do cliente, que
envia mensagens de descoberta, do papel passivo do servidor, que registra o
cliente e responde com uma confirmação. O mesmo módulo trata a descoberta do FE
pelas réplicas (`DESCOBERTA_FE`), que permite o ingresso e o retorno de RMs com a
instalação de topologia e estado.

#### (A) Implementação do subserviço e justificativas

A função `descobrir_servidor()` coordena a descoberta no lado do cliente:

1. Prepara a função de envio com `P.make_sender(sock)` e monta uma mensagem
   `DESCOBERTA` contendo o identificador da sessão do cliente.
2. Configura o timeout do socket com o intervalo informado, cujo padrão é de um
   segundo.
3. Envia a mensagem para a porta informada, usando por padrão o endereço de
   broadcast `255.255.255.255`. Um destino específico também pode ser usado,
   como o endereço de loopback em testes locais.
4. Aguarda um datagrama e o decodifica com `P.unpack()`. Se o tempo de espera
   terminar, inicia uma nova tentativa de envio.
5. Aceita apenas uma mensagem `DESCOBERTA_ACK` com a mesma sessão e retorna o par
   `(IP, porta)` de quem enviou a confirmação.

No lado do servidor, a classe `DescobertaServidor` recebe o estado compartilhado
e o socket já criado. Seu método `tratar(addr, sessao)` é chamado pelo laço
principal quando uma mensagem de descoberta é recebida (só o FE responde). Ele
registra o cliente por meio de `estado.registrar()` e envia um `DESCOBERTA_ACK`
diretamente ao endereço de origem, mantendo a mesma sessão na resposta.

O uso de broadcast permite localizar o FE sem conhecer previamente seu endereço
IP, o que também viabiliza a redescoberta após uma troca de líder. A resposta em
unicast direciona a confirmação somente ao cliente solicitante. A repetição das
tentativas permite lidar com perdas da solicitação ou da confirmação, sem exigir
uma conexão persistente.

#### (B) Sincronização e acesso a dados

O módulo não cria threads próprias. No cliente, a descoberta é executada pela
thread principal antes do início do envio das requisições. No servidor, o método
`tratar()` é executado pelo mesmo laço que recebe e encaminha os datagramas.

O dado compartilhado relevante é a tabela de clientes de `EstadoServidor`. A
descoberta não a modifica diretamente: chama `registrar()`, que protege a
consulta e a inserção com o lock do estado. Cada entrada é identificada por IP,
porta de origem e sessão. O registro cria uma entrada somente quando essa
combinação ainda não existe; assim, uma nova tentativa de descoberta da mesma
sessão não apaga o histórico de requisições já processadas.

#### (C) Principais estruturas e funções implementadas

- **`descobrir_servidor(sock, porta, sessao, destino, intervalo)`**: envia
  mensagens de descoberta, repete as tentativas e retorna o endereço do primeiro
  servidor que responder com uma confirmação válida da sessão.
- **`DescobertaServidor`**: reúne o acesso ao estado e a função de envio usada
  para responder às solicitações de descoberta.
- **`tratar(addr, sessao)`**: registra o cliente e envia a confirmação ao
  endereço de origem.
- **`estado.registrar(addr, sessao)`**: insere uma sessão ainda desconhecida na
  tabela de clientes, preservando as já registradas.
- **`P.pack_descoberta()` e `P.pack_descoberta_ack()`**: montam as mensagens
  binárias de solicitação e confirmação.
- **`P.unpack()`**: decodifica os datagramas recebidos e rejeita formatos
  inválidos.

#### (D) Primitivas de comunicação utilizadas

A comunicação usa **sockets UDP**. A solicitação de descoberta é enviada por
**broadcast** quando o destino padrão é utilizado, enquanto a confirmação é
enviada por **unicast**. O cliente usa `recvfrom()` para identificar o remetente,
e `settimeout()` limita a espera em cada tentativa. Como UDP não garante entrega,
a aplicação repete a descoberta até receber uma confirmação válida.

### 6.3. Processamento (`cmn/processamento.py`)

O subserviço de processamento implementa a lógica central do protocolo: no lado
servidor, decide se uma requisição deve ser somada e responde com um ACK (no
cluster, o FE sequencia e confirma as requisições e os RMs aplicam as operações,
seções 5.3 a 5.5); no cliente, envia uma requisição por vez e só avança quando
recebe o ACK correspondente. O estado e a tabela de clientes ficam em
`cluster/estado.py` (`EstadoServidor`).

#### (A) Implementação do subserviço e justificativas

**Lado do servidor.** O método `ProcessamentoServidor.tratar(addr, sessao,
id_req, valor)` é chamado pelo laço principal para cada `REQUISICAO` recebida:

1. Chama `estado.processar()`, que valida o ID da requisição e, se for o caso,
   atualiza os acumuladores.
2. Se o resultado for `STATUS_ERRO` (cliente não registrado), a requisição é
   ignorada e nenhum ACK é enviado.
3. Nos demais casos, envia ao cliente um ACK com o último ID processado dele, o
   número de requisições registrado nesse momento e a soma total correspondente.
4. Notifica a interface conforme o status: `STATUS_NOVA` exibe a requisição
   processada; `STATUS_DUP` exibe novamente os dados da última requisição
   registrada; `STATUS_FORA_ORDEM` exibe a requisição recebida junto com o ID
   esperado.

A decisão de processar é tomada em `EstadoServidor.processar()`. O servidor
calcula `esperado = last_req + 1` para a sessão do cliente e compara com o ID
recebido:

- `id_req == esperado`: requisição nova. Incrementa `num_reqs`, soma o valor a
  `total_sum` (limitado a 64 bits por `P.MASK64`) e atualiza a entrada do cliente.
- `id_req < esperado`: duplicata, geralmente uma retransmissão cujo ACK foi
  perdido. Nada é somado e o ACK repete os dados da última requisição processada.
- `id_req > esperado`: requisição fora de ordem. Também não altera os
  acumuladores.

Responder a duplicatas com o ACK do último ID processado é o que permite ao
cliente se recuperar da perda de um ACK: ele retransmite, o servidor reconhece a
duplicata sem somar de novo e devolve um ACK cujo ID coincide com a requisição
pendente.

**Lado do cliente.** O método `ProcessamentoCliente.enviar(valor)` executa o
ciclo stop-and-wait:

1. Monta a requisição com o ID atual (`proximo_id`) e a envia ao servidor.
2. Aguarda um datagrama com `recvfrom()`. Se o timeout do socket expirar,
   registra o evento na interface e reenvia o mesmo pacote. Após
   `SD_K_REDISCOVERY` timeouts consecutivos, refaz a descoberta preservando
   socket, sessão, ID e requisição pendente (seção 5.10).
3. Descarta mensagens inválidas e mensagens que não sejam ACK.
4. Descarta ACKs cuja sessão seja diferente da do cliente, pois eles pertencem a
   outra execução e não confirmam requisições desta.
5. Se o ID do ACK for igual ao da requisição, exibe a resposta, incrementa
   `proximo_id` e retorna. Caso contrário, trata o ACK como antigo (resposta
   atrasada de uma requisição anterior), registra o evento e continua esperando.

O timeout padrão é de 50 ms e pode ser alterado por `SD_TIMEOUT_MS`. Aguardar o
ACK antes de enviar o próximo número mantém no máximo uma requisição pendente
por cliente, o que simplifica a verificação da ordem no servidor, que só precisa
guardar o último ID processado de cada sessão.

#### (B) Sincronização e acesso a dados

O principal dado compartilhado é o `EstadoServidor`, que contém a tabela de
clientes, `num_reqs` e `total_sum`. Um `threading.RLock` protege todos esses
dados. `registrar()` e `processar()` executam a consulta e a modificação sob o
lock, de modo que a verificação do ID esperado e a atualização dos acumuladores
formam uma seção crítica. Assim, duas chamadas concorrentes não somam a mesma
requisição duas vezes nem perdem uma atualização de `total_sum`. No cluster, o
mesmo lock sustenta a `Condition` que ordena a aplicação das operações por `seq`
nos RMs.

No cliente, o módulo não cria threads nem usa locks: `enviar()` é chamado apenas
pela thread principal, e a única comunicação com outra thread é a emissão de
eventos para a interface, que usa uma fila própria.

#### (C) Principais estruturas e funções implementadas

- **`STATUS_ERRO`, `STATUS_NOVA`, `STATUS_DUP`, `STATUS_FORA_ORDEM`**: códigos
  que classificam o resultado do processamento de uma requisição.
- **`EntradaCliente`**: guarda, para cada sessão, o último ID processado
  (`last_req`), o último valor somado (`last_value`) e os totais registrados
  naquele momento (`last_num_reqs`, `last_total_sum`). Usa `__slots__` para
  reduzir o consumo de memória por cliente.
- **`EstadoServidor`**: reúne a tabela de clientes, os acumuladores globais e o
  lock que os protege.
- **`registrar(addr, sessao)`**: cria a entrada de uma sessão ainda desconhecida,
  sem reiniciar uma entrada já existente.
- **`processar(addr, sessao, id_req, valor)`**: valida o ID, atualiza os
  acumuladores quando a requisição é nova e retorna o status, a entrada do
  cliente e o ID esperado.
- **`ProcessamentoServidor.tratar()`**: aplica `processar()`, envia o ACK e
  notifica a interface.
- **`ProcessamentoCliente`**: guarda o socket, o endereço do servidor, a sessão e
  o próximo ID de requisição.
- **`enviar(valor)`**: envia uma requisição e a retransmite até receber o ACK
  correspondente.

#### (D) Primitivas de comunicação utilizadas

A comunicação usa **sockets UDP**. O servidor responde com `sendto()`, por meio
da função de envio criada por `P.make_sender()`, que também permite simular
perdas. O cliente usa `recvfrom()` para receber o ACK, e `settimeout()` limita a
espera; a exceção `socket.timeout` dispara a retransmissão. Como o UDP não
garante entrega, ordem nem ausência de duplicatas, essas garantias são
construídas pela aplicação: IDs sequenciais, ACK para cada requisição,
retransmissão por timeout e detecção de duplicatas. A exclusão mútua no estado é
feita por **`threading.RLock`**.

#### Problemas e cuidados tratados na implementação

- **Perda da requisição:** o cliente não recebe o ACK, o timeout expira e a mesma
  requisição é reenviada.
- **Perda do ACK:** o cliente retransmite, o servidor identifica a duplicata
  (`id_req < esperado`) e responde sem somar de novo. O resultado é armazenado
  antes do envio, de modo que a retransmissão receba o mesmo ACK.
- **ACKs atrasados:** um ACK com ID diferente do esperado é ignorado e registrado
  como ACK antigo.
- **Sessões diferentes:** o ACK só é aceito se trouxer a sessão do cliente, de
  modo que respostas de uma execução anterior na mesma porta não confirmam
  requisições da execução atual.
- **Overflow:** a soma é truncada em 64 bits com `P.MASK64`.
- **Cliente não registrado:** o servidor descarta a requisição e não responde.
  Nesse caso o cliente continuará retransmitindo, portanto a descoberta deve
  ocorrer antes do envio das requisições.

### 6.4. Interface (`cmn/interface.py`)

O subserviço de interface apresenta os eventos do cliente e do servidor no
terminal. A implementação separa a produção das mensagens de sua escrita: os
demais módulos colocam os eventos em uma fila, e uma thread dedicada formata os
horários e escreve a saída. As classes `InterfaceCliente`, `InterfaceServidor`,
`InterfaceFE` e `InterfaceRM` compartilham esse mecanismo por meio da classe
`_Escritor`.

#### (A) Implementação do subserviço e justificativas

A classe `_Escritor` coordena o fluxo de exibição das mensagens:

1. Define a saída, usando `sys.stdout` por padrão, cria uma `queue.SimpleQueue` e
   prepara a thread de escrita.
2. Inicia a thread quando `start()` é chamado pelo cliente ou pelo servidor.
3. Recebe os eventos por meio de `emit(ts, texto)`, que coloca o horário e o
   texto na fila sem escrever diretamente no terminal.
4. Executa `_run()` na thread de escrita, aguardando uma mensagem e reunindo as
   demais que já estiverem disponíveis em lotes de até 5.000 mensagens.
5. Formata os horários e escreve cada lote com uma chamada a `write()` e outra a
   `flush()`.
6. Ao receber `stop()`, insere o sentinela `None` na fila e aguarda o término da
   thread com `join()`.

`InterfaceServidor` define as mensagens de início e de requisições novas,
duplicadas ou fora de ordem. `InterfaceCliente` define as mensagens de servidor
encontrado, respostas, timeouts, ACKs antigos, novo FE e erros de entrada.
`InterfaceFE` e `InterfaceRM` exibem os eventos do cluster, que aparecem mesmo
sem `--show_logs`:

- **FE:** `ativado` (réplicas e quórum), `recebida` (com o `seq` atribuído e o id
  da requisição), `falha` (réplica que deixou de responder), `ingresso` (réplica
  nova ou que retornou), `membros` (réplicas atuais e quórum) e `suspenso`.
- **RM:** `falha_frontend`, `eleicao_iniciada`, `lider_eleito` (época e novo FE),
  `sincronizado`, `ativado`, `recebida` e `aplicada` (requisição vinda do FE, com
  a soma resultante) e `lacuna`.

O envio e o recebimento de cada mensagem do anel aparecem apenas nos logs de
debug (`--show_logs`).

Essa divisão evita que as threads responsáveis pela rede e pela leitura precisem
aguardar cada operação de escrita no terminal. O agrupamento em lotes reduz a
quantidade de chamadas de saída quando muitos eventos são produzidos, enquanto a
base compartilhada mantém o mesmo formato de horário e o mesmo mecanismo de
escrita em todas as interfaces.

#### (B) Sincronização e acesso a dados

A principal área de sincronização é a passagem de eventos das threads que os
produzem para a thread de escrita. Todas as threads produtoras utilizam a mesma
`queue.SimpleQueue`, cujas operações são seguras entre threads, dispensando um
lock manual. Somente a thread de escrita consome a fila e escreve na saída,
preservando a ordem em que os eventos foram enfileirados e evitando escritas
simultâneas entre seus produtores.

Os atributos usados para reutilizar o horário formatado também são acessados
apenas pela thread de escrita. O encerramento usa um sentinela: as mensagens que
aparecem antes de `None` na fila são escritas antes de a thread terminar, e
`join()` faz o fluxo principal aguardar essa conclusão. Para esse mecanismo
funcionar, os produtores devem concluir a emissão dos eventos antes do
encerramento da interface.

#### (C) Principais estruturas e funções implementadas

- **`_Escritor`**: concentra a fila, a thread de escrita, a formatação dos
  horários e o controle de início e encerramento da interface.
- **`queue.SimpleQueue`**: transporta os pares `(timestamp, texto)` entre os
  produtores de eventos e a thread que escreve no terminal.
- **`start()` e `stop()`**: iniciam a thread e coordenam seu encerramento por
  meio do sentinela `None` e de `join()`.
- **`emit(ts, texto)`**: enfileira um evento para exibição posterior.
- **`_run()`**: consome os eventos, reúne as mensagens disponíveis e escreve os
  lotes na saída configurada.
- **`_stamp(ts)`**: formata o horário e reutiliza o resultado enquanto o segundo
  do timestamp não mudar.
- **`InterfaceServidor.inicio()` e `requisicao()`**: apresentam os contadores
  iniciais e os dados das requisições, incluindo as marcações `DUP!!` e
  `OUT_OF_ORDER!!` quando necessário.
- **`InterfaceCliente`**: fornece os métodos `servidor_encontrado()`,
  `resposta()`, `timeout()`, `ack_antigo()` e `erro()`.
- **`InterfaceFE` e `InterfaceRM`**: apresentam os eventos do cluster listados
  acima.

#### (D) Primitivas de comunicação utilizadas

A comunicação interna da interface utiliza **`queue.SimpleQueue`**. Os
produtores enviam os eventos com `put()`, e a thread de escrita recebe o primeiro
evento do lote com `get()`, que aguarda quando a fila está vazia. Os demais
eventos são retirados com `get_nowait()`, sem bloquear a formação do lote. A
execução independente é fornecida por **`threading.Thread`**, e a espera pelo
encerramento é feita com **`join()`**. A saída usa `write()` e `flush()` sobre
`sys.stdout` ou sobre o objeto informado na criação da interface. O módulo não
envia mensagens pela rede.

### 6.5. Servidor (`servidor.py`)

`servidor.py` é o ponto de entrada do lado servidor. Interpreta os argumentos
(porta UDP, `--show_logs` e `--parte1`) e inicia o `NoCluster`, que cria os
sockets do nó (seção 5.1), separa a comunicação com clientes e com o cluster e
coordena os papéis de FE e RM. O encerramento por `SIGTERM` ou `Ctrl+C` segue o
mesmo caminho: a interface escreve as mensagens pendentes e os sockets são
fechados.

Com `--parte1`, executa o servidor de nó único, descrito a seguir.

#### Servidor de nó único (`--parte1`)

##### (A) Implementação e justificativas

A função `main()` coordena o ciclo de vida do servidor:

1. Interpreta os argumentos com `interpretar_argumentos()`. A configuração do
   `stderr` é feita por `configurar_stderr()`.
2. Cria um socket UDP e ativa `SO_REUSEADDR`.
3. Solicita um buffer de recepção de 16 MiB com `SO_RCVBUF`. Se o sistema não
   permitir, registra um aviso e segue com o tamanho padrão.
4. Associa o socket a todas as interfaces (`bind(('', porta))`).
5. Cria `EstadoServidor`, `InterfaceServidor`, `DescobertaServidor` e
   `ProcessamentoServidor`, compartilhando o mesmo socket e o mesmo estado.
6. Registra um tratador para `SIGTERM` que gera `KeyboardInterrupt`, para que o
   encerramento por esse sinal siga o mesmo caminho de um `Ctrl+C`.
7. Inicia a interface e exibe os contadores iniciais.
8. Entra no laço de recepção.

Em cada iteração, o servidor lê um datagrama com `recvfrom(64)` e o decodifica
com `P.unpack()`: mensagens inválidas (`None`) são descartadas com um aviso;
`REQUISICAO` é encaminhada a `processamento.tratar()`; `DESCOBERTA` é encaminhada
a `descoberta.tratar()`; qualquer outro tipo é registrado como inesperado e
ignorado.

Decisões:

- **Vincular a todas as interfaces:** o `bind` em `''` permite receber tanto
  mensagens unicast quanto o broadcast da descoberta.
- **Buffer de 16 MiB:** com UDP, datagramas que chegam com o buffer cheio são
  descartados pelo sistema. Um buffer maior absorve rajadas de requisições vindas
  de vários clientes. O sistema operacional pode limitar o valor efetivo.
- **Laço único:** processar as mensagens em sequência, em uma só thread, preserva
  a ordem de chegada e dispensa coordenação entre threads de recepção.
- **Tratamento de `SIGTERM`:** garante que o servidor encerre a interface e feche
  o socket mesmo quando é finalizado por outro processo, como ocorre nos testes
  automatizados.

##### (B) Sincronização e acesso a dados

O servidor tem duas threads: a **principal**, que executa o laço de recepção e
chama os subserviços de descoberta e processamento, e a **thread de escrita da
interface**, criada por `ui.start()`. O estado compartilhado é acessado somente
pela thread principal; a comunicação com a thread da interface ocorre apenas pela
fila interna de `InterfaceServidor`.

O bloco `finally` garante o encerramento ordenado: primeiro `ui.stop()`, que
insere o sentinela na fila e aguarda a thread de escrita terminar, e depois
`sock.close()`. Como o laço de recepção, único produtor de eventos, já terminou
nesse ponto, nenhum evento é emitido após o encerramento da interface.

##### (C) e (D) Estruturas e primitivas

O servidor usa um **socket UDP** (`socket.AF_INET`, `socket.SOCK_DGRAM`) criado
uma única vez e associado à porta informada com `bind()`. Como UDP não tem
conexão, não há `listen()` nem `accept()`: um mesmo socket recebe os datagramas
de todos os clientes com `recvfrom()`, que também informa o endereço do
remetente. As opções `SO_REUSEADDR` e `SO_RCVBUF` são configuradas com
`setsockopt()`. Para o encerramento, usa o módulo `signal` e o tratamento da
exceção `KeyboardInterrupt`. As demais estruturas são `EstadoServidor`,
`DescobertaServidor`, `ProcessamentoServidor` e `InterfaceServidor`.

##### Problemas e cuidados tratados

- **Datagramas inválidos:** como qualquer processo pode enviar dados à porta do
  servidor, toda mensagem passa por `P.unpack()` antes de ser usada, e formatos
  inválidos são descartados sem interromper o servidor.
- **Rajadas de requisições:** o buffer de recepção ampliado reduz perdas; as que
  ainda ocorrerem são tratadas pela retransmissão do cliente.
- **Tamanho de leitura:** `recvfrom(64)` é suficiente para as mensagens de
  tamanho fixo do protocolo.
- **Encerramento limpo:** a conversão de `SIGTERM` e o bloco `finally` asseguram
  que a interface escreva as mensagens pendentes e que o socket seja fechado.
- **Logs de depuração:** são controlados por `--show_logs`, sem interferir na
  saída normal da interface.

### 6.6. Cliente (`cliente.py`)

O cliente recebe números digitados pelo usuário e os encaminha ao FE para que
sejam somados. A implementação separa a leitura da entrada do processamento das
requisições, usa UDP para a comunicação e delega a lógica do protocolo ao módulo
`cmn/processamento.py`.

#### (A) Implementação e justificativas

A função `main()` coordena o ciclo de vida do cliente:

1. Valida os argumentos de execução: a porta do servidor e, opcionalmente, seu
   endereço IP.
2. Cria e configura um socket UDP, habilitando broadcast para permitir a
   descoberta do FE na rede.
3. Inicializa `InterfaceCliente` e chama `descobrir_servidor()` para localizar o
   FE. Quando um endereço é informado na linha de comando, ele é usado para
   direcionar a descoberta.
4. Cria `ProcessamentoCliente`, responsável por encaminhar as requisições e
   tratar a comunicação do protocolo, inclusive a redescoberta.
5. Cria a fila de entrada e inicia uma thread para ler os números digitados.
   Enquanto isso, a thread principal retira os valores da fila e chama
   `proc.enviar(valor)`.

A função `thread_leitura(fila, ui)` lê a entrada padrão linha por linha e valida
cada valor antes de colocá-lo na fila. São aceitos apenas inteiros positivos que
não ultrapassem o limite de 64 bits definido pelo protocolo. Entradas inválidas
geram mensagens de erro pela interface e não são enviadas ao servidor.

Essa divisão evita que a leitura bloqueante do terminal impeça a thread
principal de consumir e encaminhar os valores já digitados, e concentra a
validação de entrada antes do envio.

#### (B) Sincronização e acesso a dados

A principal área de sincronização é a passagem de dados entre a thread de leitura
e a thread principal. A primeira produz números e os coloca em
`queue.Queue(maxsize=10000)`; a segunda consome esses números e os envia para
processamento. A fila fornece operações seguras entre threads, sem lock manual,
e o limite de 10.000 itens restringe seu crescimento caso a leitura produza
valores mais rápido do que o envio.

Um valor sentinela (`None`) indica que a leitura terminou: a thread de leitura o
insere ao finalizar, e a thread principal o reconhece para encerrar o consumo da
fila, sem confundi-lo com um número válido.

#### (C) Principais estruturas e funções implementadas

- **`main()`**: coordena a inicialização, a descoberta, a criação dos objetos e
  threads, o consumo da fila e o encerramento dos recursos.
- **`thread_leitura(fila, ui)`**: lê e valida as entradas do usuário, exibe erros
  e envia valores válidos para a fila.
- **`queue.Queue(maxsize=10000)`**: armazena temporariamente os números e faz a
  comunicação entre a thread que lê o terminal e a thread principal.
- **`ProcessamentoCliente`**: encapsula o envio, as retransmissões e a
  redescoberta, separados da leitura do terminal.
- **`InterfaceCliente`**: apresenta informações e erros ao usuário.
- **Socket UDP**: permite enviar e receber datagramas sem estabelecer conexão.

#### (D) Primitivas de comunicação utilizadas

A comunicação entre cliente e servidor é feita por **sockets UDP**. UDP não
garante, por si só, entrega, ordem ou ausência de duplicatas; o tratamento de
confirmações, timeouts e retransmissões fica a cargo da camada de processamento e
do protocolo da aplicação. Dentro do cliente, a comunicação entre as duas threads
é feita por **`queue.Queue`**, que transporta os valores lidos e, ao final, o
sentinela `None`.

#### Problemas e cuidados tratados na implementação

A leitura do terminal é bloqueante: executada no fluxo principal, poderia impedir
o processamento dos valores já disponíveis. A solução foi colocá-la em uma thread
separada e entregar os dados por uma fila. As entradas são validadas antes do
envio, rejeitando valores que não sejam inteiros positivos ou que excedam 64
bits. Como a comunicação UDP pode perder datagramas ou confirmações, o
tratamento de timeouts e retransmissões fica em `ProcessamentoCliente`. Ao
encerrar, o cliente chama `ui.stop()` e fecha o socket.

## 7. Decisões de projeto

### 7.1. Garantia de processamento exatamente uma vez

Cada cliente possui um identificador sequencial de requisição. O servidor
processa apenas a requisição cujo ID seja igual ao último ID processado mais um.
Mensagens duplicadas ou fora de ordem não alteram os acumuladores e recebem um
ACK com o último ID processado. A tabela de clientes, com o último resultado de
cada sessão, faz parte do estado replicado e transferido entre nós, o que
mantém a garantia após uma troca de FE. O estado permanece em memória, sem
persistência em disco.

### 7.2. Comunicação stop-and-wait, protocolo Request-Reply (RR)

O cliente envia uma requisição e aguarda o ACK correspondente antes de enviar a
próxima. Se ocorrer um timeout, retransmite a mesma mensagem. ACKs antigos são
ignorados para evitar que respostas atrasadas sejam confundidas com a
confirmação atual. O recebimento das mensagens enviadas pelo servidor não precisa
ser confirmado (o cliente não envia ACKs ao servidor).

### 7.3. Soma de 64 bits sem sinal

A soma é limitada a 64 bits por meio de uma máscara equivalente a:

``` python
& (2**64 - 1)
```

Quando o resultado ultrapassa o limite de um inteiro sem sinal de 64 bits, os
bits excedentes são descartados.

### 7.4. Identificação dos clientes

O FE identifica cada cliente pela tupla `(IP, porta de origem, UUID da sessão)`.
Isso permite distinguir vários clientes executados na mesma máquina e garante
que, se um cliente for reiniciado no mesmo endereço, a nova execução (UUID de 16
bytes diferente) não seja atrelada à anterior. A interface exibe apenas o
endereço IP. Uma nova mensagem de descoberta de um cliente já registrado não
reinicializa seu estado.

### 7.5. Concorrência e interface

No cluster, o laço principal do nó atende clientes e canais do cluster por
`select`; heartbeat e anel têm threads próprias; FE e RMs criam uma thread por
operação, com a ordem de aplicação garantida por `seq`. Um `RLock` e uma
`Condition` sobre o mesmo lock protegem o estado. Nenhum socket tem dois
receptores concorrentes, o que evita que uma thread consuma a mensagem destinada
a outra. No servidor de nó único, um único laço de recepção preserva a ordem de
processamento.

A escrita no terminal ocorre em uma thread dedicada, alimentada por uma fila. As
mensagens são agrupadas em lotes para reduzir operações de escrita e evitar que
a exibição atrase o processamento da rede.

### 7.6. Formato das mensagens

As mensagens são binárias, possuem tamanho fixo e utilizam `struct` com
ordenação *big-endian*, o que permite validar e decodificar os pacotes de forma
direta. O protocolo tem 16 tipos; os quatro básicos são:

| Mensagem | Tipo | Conteúdo |
|---|---|---|
| `DESCOBERTA` | 1 | Solicitação de descoberta do servidor. |
| `DESCOBERTA_ACK` | 2 | Confirmação da descoberta. |
| `REQUISICAO` | 3 | ID da requisição e valor a somar. |
| `ACK` | 4 | Último ID processado, quantidade global de requisições e soma acumulada imediatamente após o processamento da requisição. |

Os demais tipos cobrem heartbeat, eleição em anel, replicação, estado, topologia
e descoberta do FE. `CONSULTA_ESTADO` tem tipo 16; nenhum tipo anterior foi
renumerado.

### 7.7. Formato do timeout

A especificação não define completamente a mensagem de timeout do cliente. Nesta
implementação, a interface exibe `TIMEOUT!! resending`, acompanhada do endereço
do servidor, do ID da requisição e do valor reenviado. Esse formato pode ser
ajustado em `cmn/interface.py`, caso seja necessário seguir um padrão específico.

### 7.8. Estado maior que um datagrama

A solução inicialmente planejada era fragmentar o estado e reagrupá-lo
(`ReagrupadorEstado`). Por simplificação acordada pelo grupo, a fragmentação foi
retirada e mantém-se o limite de 1.400 bytes (seção 5.11).

## 8. Limitações conhecidas

* Inicialização do sistema exige que apenas um servidor seja ligado no início do
programa. Como o frontend contém a versão autoritativa da topologia e os nós só
a descobrem no início do programa durante a etapa de descoberta, caso mais de
um servidor inicie antes da primeira eleição, estes servidores podem se auto-eleger
frontends, violando a propriedade de que apenas um frontend pode estar ativo.
* A mesma situação do item anterior vale para casos de particionamento de rede:
torna-se impossível distinguir a falha de um frontend de uma falha no canal de
comunicação a partir unicamente de trocas de mensagens.
* Estado apenas em memória; sem persistência em disco.
* Transferência de estado limitada a 25 sessões acumuladas (1.400 bytes por
  datagrama).
* Sem reconciliação de estados divergentes após a eleição: o sistema sinaliza
  `sincronizacao_bloqueada` e repete a consulta. A queda do FE durante aplicação
  parcial pode deixar o serviço bloqueado. Essa é uma limitação deliberada do
  escopo acordado, e não uma garantia de continuidade para qualquer instante de
  falha.
* `MSG_NOVO_FE` existe, mas não está conectado; o redirecionamento dos clientes
  ocorre por timeout e redescoberta.
* Com destino fixo no cliente (`python3 -m src.cliente 4000 127.0.0.4`), a
  redescoberta consulta o mesmo endereço e não encontra outro FE.
* `SD_TIMEOUT_RM_S` é lida e validada, mas não é usada.
* O modo sem RMs pressupõe um único FE ativo; não resolve partições de rede nem a
  perda do último estado em memória.

# Serviço Distribuído de Soma sobre UDP

O servidor executável descrito neste documento continua sendo o da Parte 1
até a integração do cluster da Parte 2.

**INF01085 -- Trabalho Prático, Parte 1**

Implementação de um serviço distribuído de soma utilizando Python 3 e
UDP, sem bibliotecas externas. Testado em Linux. Feito por Antonio de Pádua, 
Kamille K. Pimentel, Victor L. R. Canesin e Vitor A. Arguilar.

## 1. Estrutura do projeto

| Arquivo | Responsabilidade |
|---|---|
| `servidor.py` | Inicializa o servidor, recebe mensagens UDP e encaminha cada mensagem ao serviço correspondente. |
| `cliente.py` | Coordena a entrada dos números, a descoberta do servidor e o envio das requisições de soma. |
| `protocolo.py` | Define os tipos, os formatos binários e as funções de codificação e decodificação das mensagens. Também permite simular perdas de pacotes. |
| `descoberta.py` | Implementa a descoberta do servidor por broadcast e a resposta de confirmação enviada ao cliente. |
| `processamento.py` | Gerencia o processamento das requisições, os ACKs, as retransmissões e o estado dos clientes e dos acumuladores do servidor. |
| `interface.py` | Exibe os eventos do cliente e do servidor por meio de uma thread dedicada à escrita no terminal. |
| `teste_local.py` | Executa um teste automatizado com um servidor e vários clientes, comparando a soma obtida com a esperada. |


## 2. Como executar

Execute os comandos na raiz do repositório, usando módulos (`python -m src...`).
Os comandos abaixo pressupõem que um ambiente virtual esteja ativado. Se
não estiver usando um ambiente virtual, você pode executar os programas
com `python3` no macOS/Linux ou com `python` no Windows, conforme a
instalação disponível.

### 2.1. Servidor

Em uma máquina que atuará como servidora, execute:

``` bash
python -m src.servidor 4000
```

Em macOS/Linux, também é possível usar:

``` bash
python3 -m src.servidor 4000
```

O argumento `4000` representa a porta UDP utilizada pelo serviço. É
possível escolher outra porta disponível, desde que ela seja utilizada
pelos clientes correspondentes.

O servidor permanece ativo, aguardando mensagens de descoberta e
requisições dos clientes.

### 2.2. Cliente

Em cada máquina cliente, execute:

``` bash
python -m src.cliente 4000
```

Em macOS/Linux, também é possível usar:

``` bash
python3 -m src.cliente 4000
```

O cliente utiliza a porta informada para localizar o servidor por
broadcast. Para funcionar entre máquinas diferentes, elas devem ter
conectividade de rede adequada, e o tráfego UDP e de broadcast precisa
ser permitido pela configuração da rede.

Após encontrar o servidor, digite um número inteiro positivo por linha e
pressione `Enter`. Cada número será enviado para processamento, e o
cliente aguardará a confirmação antes de enviar o próximo.

Para encerrar a entrada de dados:

-   `Ctrl+D` (macOS/Linux): encerra a entrada e permite processar os
    números já recebidos.
-   `Ctrl+Z` e, em seguida, `Enter` (Windows/CMD): sinaliza o fim da
    entrada.
-   `Ctrl+C`: interrompe o cliente.

### 2.3. Execução na mesma máquina

Abra dois terminais e ative o ambiente virtual em ambos.

No primeiro terminal, inicie o servidor:

``` bash
python -m src.servidor 4000
```

No segundo terminal, inicie o cliente informando o endereço de loopback:

``` bash
python -m src.cliente 4000 127.0.0.1
```

O segundo argumento é opcional e define o endereço usado na descoberta.
Ele é útil para testes locais, pois substitui o broadcast padrão
`255.255.255.255`.

### 2.4. Entrada redirecionada

Também é possível enviar números a partir de um comando ou arquivo, sem
digitá-los manualmente. Por exemplo, em ambientes com o comando `seq`:

``` bash
seq 1 1000000 | python -m src.cliente 4000
```

Nesse exemplo, o cliente lê os números de 1 a 1.000.000 e os envia
sequencialmente ao servidor.

### 2.5. Logs

Foram implementados logs de debug em alguns pontos do programa para facilitar a depuração do programa.
Eles podem ser ativados a partir da flag `--show_logs` tanto no cliente quanto no servidor.

## 3. Testes
### 3.1. Teste automatizado

O arquivo `teste_local.py` inicia um servidor e vários clientes na mesma
máquina, gera números aleatórios e verifica se a soma registrada pelo
servidor corresponde à soma esperada.

Execute os testes em um terminal, sem iniciar outro servidor manualmente
na mesma porta escolhida pelo teste.

**Teste padrão**

``` bash
python -m src.testes.teste_local
```

Utiliza 4 clientes, com 500 requisições por cliente e sem perda
simulada.

**Personalizar clientes e requisições**

``` bash
python -m src.testes.teste_local 4 500
```

Os argumentos representam:

1.  Quantidade de clientes.
2.  Número de requisições por cliente.

**Teste com perda simulada de pacotes**

``` bash
python -m src.testes.teste_local 4 500 0.2
```

O terceiro argumento define a fração de perda simulada: `0.2`
corresponde a 20%.

Ao final, o programa exibe a quantidade total de requisições, o tempo de
execução, a taxa de requisições por segundo, as duplicatas registradas e
a comparação entre as somas. Retorna código de saída `0` se o teste
passar ou `1` se falhar.

### 3.2 Regressão de sessões

Na raiz do repositório, execute os testes determinísticos (sem rede):

```bash
python -m unittest discover -s test -p "test_sessoes.py" -v
```

Para testar o servidor real via UDP em loopback, incluindo o fechamento e a reabertura de um socket cliente na mesma porta:

```bash
python -m unittest discover -s test -p "test_sessoes_udp.py" -v
```

Esses testes verificam isolamento entre sessões, descoberta repetida, duplicatas atrasadas, ACKs de outra sessão, 
retransmissões e validação dos formatos. Os testes UDP precisam de permissão de comunicação local e encerram os 
servidores que iniciam.

## 4. Variáveis de ambiente

O cliente e o frontend leem `src/.env` por meio de `config.py`, sem dependências
externas. Valores exportados no ambiente têm precedência. Os comentários do
arquivo explicam a finalidade de cada parâmetro; as demais partes do cluster
ainda precisam conectar sua configuração a essa leitura.

| Variável | Função | Padrão |
|---|---|---|
| `SD_TIMEOUT_MS` | Define o tempo de espera do cliente por uma resposta, em milissegundos. Após o timeout, a requisição é reenviada. | `50` |
| `SD_K_REDISCOVERY` | Define quantos timeouts consecutivos provocam nova descoberta, preservando sessão e pedido pendente. | `3` |
| `SD_FE_MAX_PENDENTES` | Limita os pedidos simultâneos admitidos pelo frontend. | `64` |
| `SD_RETRANSMISSAO_S` | Intervalo de reenvio da mesma operação, em segundos. | `0.05` |
| `SD_FE_RESPOSTA_S` | Prazo por operação para todos os RMs responderem; marca os ausentes como inativos. | `0.05` |
| `SD_LOSS` | Define a fração de pacotes descartados artificialmente durante o envio, para testar a tolerância a perdas. | `0` |

**Configurar um timeout de 50 milissegundos** (exemplo para
macOS/Linux):

``` bash
SD_TIMEOUT_MS=50 python3 -m src.cliente 4000 127.0.0.1
```

A simulação de perdas é destinada a testes. Sem `SD_LOSS` configurada, o
envio utiliza diretamente o método `sendto` do socket.

## 5. Detalhes da implementação

Esta seção descreve a organização interna dos módulos, incluindo suas
principais funções, classes, threads e mecanismos de comunicação. Os
detalhes de cada arquivo podem ser ampliados pelos responsáveis por sua
implementação.

### 5.1. Protocolo (`protocolo.py`)

O protocolo (importado nos scripts como `P`) define a estrutura das mensagens e as funções responsáveis por serializar 
(_pack_) e desserializar (_unpack_) os dados. Foram definidos 3 tipos de mensagens:

- `_DESCOBERTA`: contém um byte para diferenciar mensagens de descoberta de ACKs de 
                 descoberta e um campo de 16 bytes com o identificador de sessão.
- `_REQ`: contém um byte para indicar que a mensagem é uma requisição de um cliente,
          um campo de 16 bytes para identificar a sessão, o id da requisição e o
          valor a ser somado.
- `_ACK`: contém um byte para indicar que a mensagem é um ACK de uma requisição,
          um campo de 16 bytes para identificar a sessão, o id da requisição à qual o
          ACK responde, o número de requisições atendidas pelo servidor até o momento
          e o valor da soma total logo após o processamento da requisição.

O script também define a função `make_sender`, que retorna uma função com uma taxa de
perdas igual à definida na variável de ambiente `SD_LOSS`.

### 5.2. Descoberta (`descoberta.py`)

O subserviço de descoberta permite que o cliente localize o servidor antes
de enviar os números para processamento. A implementação separa o papel
ativo do cliente, que envia mensagens de descoberta, do papel passivo do
servidor, que registra o cliente e responde com uma confirmação. Os formatos
das mensagens e a função de envio são fornecidos pelo módulo `protocolo.py`.

#### (A) Implementação do subserviço e justificativas

A função `descobrir_servidor()` coordena a descoberta no lado do cliente:

1. Prepara a função de envio com `P.make_sender(sock)` e monta uma mensagem
`DESCOBERTA` contendo o identificador da sessão do cliente.
2. Configura o timeout do socket com o intervalo informado, cujo padrão é
de um segundo.
3. Envia a mensagem para a porta informada, usando por padrão o endereço de
broadcast `255.255.255.255`. Um destino específico também pode ser usado,
como o endereço de loopback em testes locais.
4. Aguarda um datagrama e o decodifica com `P.unpack()`. Se o tempo de espera
terminar, inicia uma nova tentativa de envio.
5. Aceita apenas uma mensagem `DESCOBERTA_ACK` com a mesma sessão e retorna
o par `(IP, porta)` do servidor que enviou a confirmação.

No lado do servidor, a classe `DescobertaServidor` recebe o estado
compartilhado e o socket já criado. Seu método `tratar(addr, sessao)` é
chamado pelo loop principal do servidor quando uma mensagem de descoberta
é recebida. Ele registra o cliente por meio de `estado.registrar()` e envia
um `DESCOBERTA_ACK` diretamente ao endereço de origem, mantendo a mesma
sessão na resposta.

O uso de broadcast permite localizar um servidor sem conhecer previamente
seu endereço IP. A resposta em unicast direciona a confirmação somente ao
cliente solicitante. A repetição das tentativas permite lidar com perdas
da solicitação ou da confirmação, sem exigir uma conexão persistente.

#### (B) Sincronização e acesso a dados

O módulo não cria threads próprias. No cliente, a descoberta é executada
pela thread principal antes do início do envio das requisições. No servidor,
o método `tratar()` é executado pelo mesmo loop que recebe e encaminha os
datagramas aos demais subserviços.

O dado compartilhado relevante é a tabela de clientes de `EstadoServidor`.
A descoberta não modifica essa tabela diretamente: chama `registrar()`, que
protege a consulta e a inserção com um `threading.Lock`. Cada entrada é
identificada por IP, porta de origem e sessão.

O registro cria uma entrada somente quando essa combinação ainda não
existe. Assim, uma nova tentativa de descoberta da mesma sessão não apaga
o histórico de requisições já processadas. A proteção do estado fica
concentrada em `EstadoServidor`, sem duplicar mecanismos de sincronização
no subserviço de descoberta.

#### (C) Principais estruturas e funções implementadas

- **`descobrir_servidor(sock, porta, sessao, destino, intervalo)`**: envia
mensagens de descoberta, repete as tentativas e retorna o endereço do
primeiro servidor que responder com uma confirmação válida da sessão.
- **`DescobertaServidor`**: reúne o acesso ao estado do servidor e a função
de envio utilizada para responder às solicitações de descoberta.
- **`tratar(addr, sessao)`**: registra o cliente e envia a confirmação de
descoberta ao endereço de origem.
- **`estado.registrar(addr, sessao)`**: insere uma sessão ainda desconhecida
na tabela de clientes, preservando o estado das sessões já registradas.
- **`P.pack_descoberta()` e `P.pack_descoberta_ack()`**: montam as mensagens
binárias de solicitação e confirmação com o identificador da sessão.
- **`P.unpack()`**: decodifica os datagramas recebidos e rejeita formatos
inválidos.
- **`P.make_sender(sock)`**: fornece a função de envio UDP e permite usar a
simulação de perdas definida pelo protocolo.

#### (D) Primitivas de comunicação utilizadas

A comunicação entre cliente e servidor utiliza **sockets UDP**. A
solicitação de descoberta é enviada por **broadcast** quando o destino
padrão é utilizado, enquanto a confirmação é enviada por **unicast** ao
endereço e à porta de origem do cliente.

O cliente usa `recvfrom()` para receber a resposta e identificar seu
remetente. O timeout configurado com `settimeout()` limita a espera por um
datagrama em cada tentativa. Como UDP não garante entrega, a aplicação
repete a descoberta até receber uma confirmação válida. Dentro do servidor,
o acesso ao registro dos clientes é coordenado por um **`threading.Lock`**
no objeto de estado compartilhado.

### 5.3. Processamento (`processamento.py`)

O subserviço de processamento implementa a lógica central do protocolo: no
servidor, decide se uma requisição deve ser somada e responde com um ACK; no
cliente, envia uma requisição por vez e só avança quando recebe o ACK
correspondente.

#### (A) Implementação do subserviço e justificativas

**Lado do servidor.** O método `ProcessamentoServidor.tratar(addr, sessao,
id_req, valor)` é chamado pelo loop principal do servidor para cada
`REQUISICAO` recebida:

1. Chama `estado.processar()`, que valida o ID da requisição e, se for o caso,
   atualiza os acumuladores.
2. Se o resultado for `STATUS_ERRO` (cliente não registrado), a requisição é
   ignorada e nenhum ACK é enviado.
3. Nos demais casos, envia ao cliente um ACK com o último ID processado dele,
   o número de requisições registrado nesse momento e a soma total
   correspondente.
4. Notifica a interface conforme o status: `STATUS_NOVA` exibe a requisição
   processada; `STATUS_DUP` exibe novamente os dados da última requisição
   registrada; `STATUS_FORA_ORDEM` exibe a requisição recebida junto com o ID
   esperado.

A decisão de processar é tomada em `EstadoServidor.processar()`. O servidor
calcula `esperado = last_req + 1` para a sessão do cliente e compara com o ID
recebido:

- `id_req == esperado`: requisição nova. O servidor incrementa `num_reqs`,
  soma o valor a `total_sum` (limitado a 64 bits por `P.MASK64`) e atualiza a
  entrada do cliente.
- `id_req < esperado`: duplicata, geralmente uma retransmissão cujo ACK foi
  perdido. Nada é somado e o ACK repete os dados da última requisição
  processada.
- `id_req > esperado`: requisição fora de ordem. Também não altera os
  acumuladores.

Responder a duplicatas com o ACK do último ID processado é o que permite ao
cliente se recuperar da perda de um ACK. O cliente retransmite, o servidor
reconhece a duplicata sem somar de novo e devolve um ACK cujo ID coincide com
a requisição pendente.

**Lado do cliente.** O método `ProcessamentoCliente.enviar(valor)` executa o
ciclo stop-and-wait:

1. Monta a requisição com o ID atual (`proximo_id`) e a envia ao servidor.
2. Aguarda um datagrama com `recvfrom()`. Se o timeout do socket expirar,
   registra o evento na interface e reenvia o mesmo pacote.
3. Descarta mensagens inválidas, mensagens que não sejam ACK e mensagens vindas
   de um endereço diferente do servidor.
4. Descarta ACKs cuja sessão seja diferente da do cliente, pois eles pertencem
   a outra execução e não confirmam requisições desta.
5. Se o ID do ACK for igual ao da requisição, exibe a resposta, incrementa
   `proximo_id` e retorna. Caso contrário, trata o ACK como antigo (resposta
   atrasada de uma requisição anterior), registra o evento e continua
   esperando.

O timeout padrão é de 50 ms e pode ser alterado por `SD_TIMEOUT_MS`.
Aguardar o ACK antes de enviar o próximo número mantém no máximo uma
requisição pendente por cliente, o que simplifica a verificação da ordem no
servidor, que só precisa guardar o último ID processado de cada sessão.

#### (B) Sincronização e acesso a dados

O principal dado compartilhado é o `EstadoServidor`, que contém a tabela de
clientes, `num_reqs` e `total_sum`. Um único `threading.Lock` protege todos
esses dados. `registrar()` e `processar()` executam a consulta e a modificação
dentro de `with self.lock`, de modo que a verificação do ID esperado e a
atualização dos acumuladores formam uma seção crítica. Assim, duas
chamadas concorrentes não poderiam somar a mesma requisição duas vezes nem
perder uma atualização de `total_sum`.

Na implementação atual, o servidor tem um único loop de recepção e, portanto,
uma única thread acessa o estado. O lock é uma salvaguarda para eventuais
threads adicionais. 

No cliente, o módulo não cria threads nem usa locks. `enviar()` é chamado
apenas pela thread principal, e a única comunicação com outra thread é a
emissão de eventos para a interface, que usa uma fila própria.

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
- **`ProcessamentoCliente`**: guarda o socket, o endereço do servidor, a sessão
  e o próximo ID de requisição.
- **`enviar(valor)`**: envia uma requisição e a retransmite até receber o ACK
  correspondente.

#### (D) Primitivas de comunicação utilizadas

A comunicação usa **sockets UDP**. O servidor responde com `sendto()`, por meio
da função de envio criada por `P.make_sender()`, que também permite simular
perdas. O cliente usa `recvfrom()` para receber o ACK e conferir o endereço de
origem, e `settimeout()` para limitar a espera. A exceção `socket.timeout`
dispara a retransmissão.

Como o UDP não garante entrega, ordem nem ausência de duplicatas, essas
garantias são construídas pela aplicação: IDs sequenciais, ACK para cada
requisição, retransmissão por timeout e detecção de duplicatas no servidor. A
exclusão mútua no estado do servidor é feita por **`threading.Lock`**.

#### Problemas e cuidados tratados na implementação

- **Perda da requisição:** o cliente não recebe o ACK, o timeout expira e a
  mesma requisição é reenviada.
- **Perda do ACK:** o cliente retransmite, o servidor identifica a duplicata
  (`id_req < esperado`) e responde sem somar de novo.
- **ACKs atrasados:** um ACK com ID diferente do esperado é ignorado e
  registrado como ACK antigo, para não ser confundido com a confirmação da
  requisição atual.
- **Sessões diferentes:** o ACK só é aceito se trouxer a sessão do cliente, de
  modo que respostas de uma execução anterior na mesma porta não confirmam
  requisições da execução atual.
- **Overflow:** a soma é truncada em 64 bits com `P.MASK64`.
- **Cliente não registrado:** o servidor descarta a requisição e não responde.
  Nesse caso o cliente continuará retransmitindo, portanto a descoberta deve
  ocorrer antes do envio das requisições.

### 5.4. Interface (`interface.py`)

  O subserviço de interface apresenta os eventos do cliente e do servidor no
  terminal. A implementação separa a produção das mensagens de sua escrita:
  os demais módulos colocam os eventos em uma fila, e uma thread dedicada
  formata os horários e escreve a saída. As classes `InterfaceCliente` e
  `InterfaceServidor` compartilham esse mecanismo por meio da classe
  `_Escritor`.

#### (A) Implementação do subserviço e justificativas

  A classe `_Escritor` coordena o fluxo de exibição das mensagens:

  1. Define a saída, usando `sys.stdout` por padrão, cria uma
  `queue.SimpleQueue` e prepara a thread de escrita.
  2. Inicia a thread quando `start()` é chamado pelo cliente ou pelo servidor.
  3. Recebe os eventos por meio de `emit(ts, texto)`, que coloca o horário e o
  texto na fila sem escrever diretamente no terminal.
  4. Executa `_run()` na thread de escrita, aguardando uma mensagem e reunindo
  as demais que já estiverem disponíveis em lotes de até 5.000 mensagens.
  5. Formata os horários e escreve cada lote com uma chamada a `write()` e
  outra a `flush()`.
  6. Ao receber `stop()`, insere o sentinela `None` na fila e aguarda o término
  da thread com `join()`.

  `InterfaceServidor` define as mensagens de início e de requisições novas,
  duplicadas ou fora de ordem. `InterfaceCliente` define as mensagens de
  servidor encontrado, respostas, timeouts, ACKs antigos e erros de entrada.
  Esses métodos montam o texto do evento e delegam sua exibição a `emit()`.

  Essa divisão evita que as threads responsáveis pela rede e pela leitura
  precisem aguardar cada operação de escrita no terminal. O agrupamento em
  lotes reduz a quantidade de chamadas de saída quando muitos eventos são
  produzidos, enquanto a base compartilhada mantém o mesmo formato de horário
  e o mesmo mecanismo de escrita nas duas interfaces.

#### (B) Sincronização e acesso a dados

  A principal área de sincronização é a passagem de eventos das threads que
  os produzem para a thread de escrita. No cliente, por exemplo, a thread de
  leitura pode emitir erros enquanto a thread principal emite eventos da
  comunicação com o servidor. Ambas utilizam a mesma `queue.SimpleQueue`.

  Essa fila fornece operações seguras para uso entre threads, dispensando um
  lock manual para inserir e retirar mensagens. Somente a thread de escrita
  consome a fila e escreve na saída da interface, preservando a ordem em que
  os eventos foram enfileirados e evitando escritas simultâneas entre seus
  produtores.

  Os atributos usados para reutilizar o horário formatado também são
  acessados apenas pela thread de escrita. Já o encerramento usa um sentinela:
  as mensagens que aparecem antes de `None` na fila são escritas antes de a
  thread terminar, e `join()` faz o fluxo principal aguardar essa conclusão.
  Para esse mecanismo funcionar, os produtores devem concluir a emissão dos
  eventos antes do encerramento da interface.

#### (C) Principais estruturas e funções implementadas

  - **`_Escritor`**: concentra a fila, a thread de escrita, a formatação dos
  horários e o controle de início e encerramento da interface.
  - **`queue.SimpleQueue`**: transporta os pares `(timestamp, texto)` entre os
  produtores de eventos e a thread que escreve no terminal.
  - **`start()` e `stop()`**: iniciam a thread e coordenam seu encerramento
  por meio do sentinela `None` e de `join()`.
  - **`emit(ts, texto)`**: enfileira um evento para exibição posterior.
  - **`_run()`**: consome os eventos, reúne as mensagens disponíveis e escreve
  os lotes na saída configurada.
  - **`_stamp(ts)`**: formata o horário e reutiliza o resultado enquanto o
  segundo do timestamp não mudar.
  - **`InterfaceServidor.inicio()` e `requisicao()`**: apresentam os
  contadores iniciais e os dados das requisições, incluindo as marcações
  `DUP!!` e `OUT_OF_ORDER!!` quando necessário.
  - **`InterfaceCliente`**: fornece os métodos `servidor_encontrado()`,
  `resposta()`, `timeout()`, `ack_antigo()` e `erro()` para apresentar os
  eventos correspondentes do cliente.

#### (D) Primitivas de comunicação utilizadas

  A comunicação interna da interface utiliza **`queue.SimpleQueue`**, uma
  fila sincronizada da biblioteca padrão do Python. Os produtores enviam os
  eventos com `put()`, e a thread de escrita recebe o primeiro evento do lote
  com `get()`, que aguarda quando a fila está vazia. Os demais eventos são
  retirados com `get_nowait()`, sem bloquear a formação do lote.

  A execução independente é fornecida por **`threading.Thread`**, e a espera
  pelo encerramento é feita com **`join()`**. A saída usa `write()` e `flush()`
  sobre `sys.stdout` ou sobre o objeto informado na criação da interface. O
  módulo não envia mensagens pela rede: recebe dos outros módulos os dados
  que serão apresentados ao usuário.

### 5.5. Servidor (`servidor.py`)

`servidor.py` é o ponto de entrada do lado servidor. Ele cria o socket UDP, monta
os subserviços de descoberta, processamento e interface, e executa um loop que
recebe cada datagrama, o decodifica e o encaminha ao subserviço responsável.
Toda a lógica de protocolo fica nos outros módulos; `servidor.py` apenas
inicializa os componentes e faz o roteamento das mensagens.

#### (A) Implementação e justificativas

A função `main()` coordena o ciclo de vida do servidor:

1. Interpreta os argumentos com `interpretar_argumentos()`: a porta UDP e a
   flag opcional `--show_logs`, que controla a exibição dos logs de debug.
   A configuração do `stderr` é feita por `configurar_stderr()`.
2. Cria um socket UDP e ativa `SO_REUSEADDR`.
3. Solicita um buffer de recepção de 16 MiB com `SO_RCVBUF`. Se o sistema não
   permitir, registra um aviso e segue com o tamanho padrão.
4. Associa o socket a todas as interfaces (`bind(('', porta))`).
5. Cria `EstadoServidor`, `InterfaceServidor`, `DescobertaServidor` e
   `ProcessamentoServidor`, compartilhando o mesmo socket e o mesmo estado.
6. Registra um tratador para `SIGTERM` que gera `KeyboardInterrupt`, para que o
   encerramento por esse sinal siga o mesmo caminho de um `Ctrl+C`.
7. Inicia a interface e exibe os contadores iniciais.
8. Entra no loop de recepção.

Em cada iteração do loop, o servidor lê um datagrama com `recvfrom(64)` e o
decodifica com `P.unpack()`:

- se a mensagem for inválida (`None`), ela é descartada e um aviso é
  registrado;
- se for `REQUISICAO`, é encaminhada a `processamento.tratar()`;
- se for `DESCOBERTA`, é encaminhada a `descoberta.tratar()`;
- qualquer outro tipo é registrado como inesperado e ignorado.

Algumas decisões merecem justificativa:

- **Vincular a todas as interfaces:** o `bind` em `''` permite receber tanto
  mensagens unicast quanto o broadcast da descoberta.
- **Buffer de 16 MiB:** com UDP, datagramas que chegam com o buffer cheio são
  descartados pelo sistema. Um buffer maior absorve rajadas de requisições
  vindas de vários clientes. O sistema operacional pode limitar o valor
  efetivo.
- **Loop único:** processar as mensagens em sequência, em uma só thread,
  preserva a ordem de chegada e dispensa coordenação entre threads de
  recepção.
- **Tratamento de `SIGTERM`:** garante que o servidor encerre a interface e
  feche o socket mesmo quando é finalizado por outro processo, como ocorre nos
  testes automatizados.

#### (B) Sincronização e acesso a dados

O servidor tem duas threads:

- a **thread principal**, que executa o loop de recepção e chama os
  subserviços de descoberta e processamento;
- a **thread de escrita da interface**, criada por `ui.start()`, que consome os
  eventos da fila e escreve no terminal.

O estado compartilhado (`EstadoServidor`) é acessado somente pela thread
principal. A comunicação com a thread da
interface ocorre apenas pela fila interna de `InterfaceServidor`, de modo que
`servidor.py` não precisa de nenhum mecanismo de sincronização adicional.

O bloco `finally` garante o encerramento ordenado: primeiro `ui.stop()`, que
insere o sentinela na fila e aguarda a thread de escrita terminar (as
mensagens já enfileiradas são escritas antes), e depois `sock.close()`. Como o
loop de recepção, único produtor de eventos, já terminou nesse ponto, nenhum
evento é emitido após o encerramento da interface.

#### (C) Principais estruturas e funções implementadas

- **`interpretar_argumentos()`**: define e interpreta a porta e a flag
  `--show_logs` com `argparse`.
- **`main()`**: inicializa o socket, o estado e os subserviços, e executa o
  loop de recepção e o encerramento.
- **Socket UDP**: único ponto de entrada de todas as mensagens dos clientes,
  compartilhado com os subserviços para o envio das respostas.
- **`EstadoServidor`**: estado global do servidor (clientes, número de
  requisições e soma total).
- **`DescobertaServidor`**: trata as mensagens `DESCOBERTA`.
- **`ProcessamentoServidor`**: trata as mensagens `REQUISICAO`.
- **`InterfaceServidor`**: exibe os eventos do servidor.
- **Tratador de `SIGTERM`**: converte o sinal em `KeyboardInterrupt`.

#### (D) Primitivas de comunicação utilizadas

O servidor usa um **socket UDP** (`socket.AF_INET`, `socket.SOCK_DGRAM`) criado
uma única vez e associado à porta informada com `bind()`. Como UDP não tem
conexão, não há `listen()` nem `accept()`: um mesmo socket recebe os datagramas
de todos os clientes com `recvfrom()`, que também informa o endereço do
remetente, necessário para identificar o cliente e responder a ele. As opções
`SO_REUSEADDR` e `SO_RCVBUF` são configuradas com `setsockopt()`.

Para o encerramento, o servidor usa o módulo `signal` e o tratamento da
exceção `KeyboardInterrupt`.

#### Problemas e cuidados tratados na implementação

- **Datagramas inválidos:** como qualquer processo pode enviar dados à porta do
  servidor, toda mensagem passa por `P.unpack()` antes de ser usada, e
  formatos inválidos são descartados sem interromper o servidor.
- **Rajadas de requisições:** o buffer de recepção ampliado reduz perdas
  quando muitos clientes enviam ao mesmo tempo. As perdas que ainda ocorrerem
  são tratadas pela retransmissão do cliente.
- **Tamanho de leitura:** `recvfrom(64)` é suficiente para as mensagens de
  tamanho fixo do protocolo.
- **Encerramento limpo:** a conversão de `SIGTERM` e o bloco `finally`
  asseguram que a interface escreva as mensagens pendentes e que o socket seja
  fechado mesmo em caso de interrupção.
- **Logs de depuração:** são controlados por `--show_logs`, sem interferir na
  saída normal da interface.

### 5.6. Cliente (`cliente.py`)

O cliente recebe números digitados pelo usuário e os encaminha ao servidor
para que sejam somados. A implementação separa a leitura da entrada do
processamento das requisições, usa UDP para a comunicação entre cliente e
servidor e delega a lógica do protocolo ao módulo `processamento.py`.

#### (A) Implementação e justificativas

A função `main()` coordena o ciclo de vida do cliente:

1. Valida os argumentos de execução: a porta do servidor e, opcionalmente,
   seu endereço IP.
2. Cria e configura um socket UDP, habilitando broadcast para permitir a
   descoberta do servidor na rede.
3. Inicializa `InterfaceCliente` e chama `descobrir_servidor()` para localizar
   o servidor. Quando um endereço é informado na linha de comando, ele pode
   ser usado para direcionar a execução a um servidor específico.
4. Cria `ProcessamentoCliente`, responsável por encaminhar as requisições e
   tratar a comunicação do protocolo.
5. Cria a fila de entrada e inicia uma thread para ler os números digitados.
   Enquanto isso, a thread principal retira os valores da fila e chama
   `proc.enviar(valor)`.

A função `thread_leitura(fila, ui)` lê a entrada padrão linha por linha e
valida cada valor antes de colocá-lo na fila. São aceitos apenas inteiros
positivos que não ultrapassem o limite de 64 bits definido pelo protocolo.
Entradas inválidas geram mensagens de erro pela interface e não são enviadas
ao servidor.

Essa divisão evita que a leitura bloqueante do terminal impeça a thread
principal de consumir e encaminhar os valores já digitados. Também concentra
a validação de entrada antes do envio, reduzindo a chance de dados inválidos
chegarem à camada de comunicação.

#### (B) Sincronização e acesso a dados

A principal área de sincronização neste arquivo é a passagem de dados entre
a thread de leitura e a thread principal. A primeira produz números e os
coloca em `queue.Queue(maxsize=10000)`; a segunda consome esses números e
os envia para processamento.

A classe `queue.Queue` fornece operações seguras para uso entre threads, de
modo que não é necessário implementar manualmente um mecanismo de lock para
coordenar a inserção e a retirada dos itens. O limite de 10.000 itens também
limita o crescimento da fila caso a leitura produza valores mais rapidamente
do que o processamento consiga enviá-los.

O código também usa um valor sentinela (`None`) para indicar que a leitura
terminou. A thread de leitura insere esse valor ao finalizar, e a thread
principal o reconhece para encerrar o consumo da fila. Assim, o término da
entrada é comunicado explicitamente, sem confundi-lo com um número válido.

#### (C) Principais estruturas e funções implementadas

- **`main()`**: coordena a inicialização, a descoberta do servidor, a criação
  dos objetos e threads, o consumo da fila e o encerramento dos recursos.
- **`thread_leitura(fila, ui)`**: lê e valida as entradas do usuário, exibe
  erros e envia valores válidos para a fila.
- **`queue.Queue(maxsize=10000)`**: armazena temporariamente os números e
  faz a comunicação entre a thread que lê o terminal e a thread principal.
- **Thread de leitura**: executa `thread_leitura()` de forma independente,
  para que a leitura bloqueante do terminal não paralise o fluxo principal.
- **Thread principal**: consome a fila e chama `proc.enviar(valor)` para
  encaminhar cada número ao módulo de processamento.
- **`ProcessamentoCliente`**: encapsula a lógica de envio e o tratamento das
  mensagens de protocolo, mantendo essa responsabilidade separada da leitura
  do terminal.
- **`InterfaceCliente`**: apresenta informações e erros ao usuário.
- **Socket UDP**: permite enviar e receber datagramas sem estabelecer uma
  conexão TCP.

#### (D) Primitivas de comunicação utilizadas

A comunicação entre o processo cliente e o processo servidor é feita por
**sockets UDP**. O cliente usa o socket para participar da descoberta do
servidor e para enviar as requisições de soma. UDP não garante, por si só,
entrega, ordem ou ausência de duplicatas; o tratamento de confirmações,
timeouts e retransmissões fica a cargo da camada de processamento e do
protocolo da aplicação.

Dentro do próprio cliente, a comunicação entre as duas threads é feita por
**`queue.Queue`**, uma fila sincronizada da biblioteca padrão do Python.
Ela transporta os valores lidos e, ao final, o sentinela `None`. Portanto,
a fila é uma primitiva de comunicação entre threads, enquanto o socket UDP
é a primitiva usada na comunicação entre processos distintos pela rede.

#### Problemas e cuidados tratados na implementação

Um cuidado importante é que a leitura do terminal é bloqueante: se fosse
executada diretamente no fluxo principal, poderia impedir o processamento
dos valores já disponíveis. A solução foi colocar a leitura em uma thread
separada e usar uma fila para entregar os dados à thread principal.

Outro cuidado é validar as entradas antes do envio, rejeitando valores que
não sejam inteiros positivos ou que excedam o limite de 64 bits. Para evitar
que a thread principal fique sem uma indicação clara de que não haverá mais
entradas, a thread de leitura coloca `None` na fila ao terminar.

Por fim, como a comunicação UDP pode perder datagramas ou confirmações, o
cliente delega o tratamento de timeouts e retransmissões a
`ProcessamentoCliente`, em vez de misturar essa lógica com a leitura do
terminal. Ao encerrar, o cliente chama `ui.stop()` e fecha o socket, liberando
os recursos utilizados.

## 6. Decisões de projeto

### 6.1. Garantia de processamento exatamente uma vez

Cada cliente possui um identificador sequencial de requisição. O
servidor processa apenas a requisição cujo ID seja igual ao último ID
processado mais um. Mensagens duplicadas ou fora de ordem não alteram os
acumuladores e recebem um ACK com o último ID processado.

Essa garantia vale durante a execução do servidor, enquanto seu estado
permanece em memória.

### 6.2. Comunicação stop-and-wait, protocolo Request-Reply (RR)

O cliente envia uma requisição e aguarda o ACK correspondente antes de
enviar a próxima. Se ocorrer um timeout, ele retransmite a mesma
mensagem. ACKs antigos são ignorados para evitar que respostas atrasadas
sejam confundidas com a confirmação atual.

Além disso, o recebimento das mensagens enviadas pelo servidor 
não precisa ser confirmado (o cliente não envia ACKs ao servidor).

### 6.3. Soma de 64 bits sem sinal

A soma é limitada a 64 bits por meio de uma máscara equivalente a:

``` python
& (2**64 - 1)
```

Quando o resultado ultrapassa o limite de um inteiro sem sinal de 64
bits, os bits excedentes são descartados.

### 6.4. Identificação dos clientes

O servidor identifica cada cliente pela tupla `(IP, porta de origem, UUID da sessão)`.
Isso permite distinguir vários clientes executados na mesma máquina, e diferencia clientes
cujo número de sessão (16 bytes) é diferente para garantir que, caso a conexão com um cliente seja
perdida e em seguida reestabelecida, esta nova conexão não esteja atrelada à conexão anterior. 
A interface exibe apenas o endereço IP.

Uma nova mensagem de descoberta de um cliente já registrado não
reinicializa seu estado registrado no servidor.

### 6.5. Concorrência e interface

O servidor utiliza um único loop de recepção de mensagens, mantendo uma
ordem de processamento. Um `Lock` protege o estado compartilhado,
permitindo maior segurança caso sejam introduzidas outras threads em
etapas futuras.

A escrita no terminal ocorre em uma thread dedicada, alimentada por uma
fila. As mensagens são agrupadas em lotes para reduzir operações de
escrita e evitar que a exibição atrase desnecessariamente o
processamento da rede.

### 6.6. Formato das mensagens

As mensagens são binárias, possuem tamanho fixo e utilizam `struct` com
ordenação *big-endian*. Isso permite validar e decodificar os pacotes de
forma direta.

Os tipos de mensagem são:

| Mensagem | Tipo | Conteúdo |
|---|---|---|
| `DESCOBERTA` | 1 | Solicitação de descoberta do servidor. |
| `DESCOBERTA_ACK` | 2 | Confirmação da descoberta. |
| `REQUISICAO` | 3 | ID da requisição e valor a somar. |
| `ACK` | 4 | Último ID processado, quantidade global de requisições e soma acumulada imediatamente após o processamento da requisição. |

### 6.7. Formato do timeout

A especificação não define completamente a mensagem de timeout do
cliente. Nesta implementação, a interface exibe `TIMEOUT!! resending`,
acompanhada do endereço do servidor, do ID da requisição e do valor
reenviado. Esse formato pode ser ajustado em `interface.py`, caso seja
necessário seguir um padrão específico exigido pelo trabalho.

## 7. Frontend da Parte 2

O frontend recebe pedidos, atribui uma sequência global e espera todos os RMs
ativos responderem ou o prazo da operação terminar. Depois exige maioria de
respostas concordantes em contagem e soma. Uma thread trata cada pedido novo;
duplicatas usam a mesma operação, sem criar outra thread ou sequência.

### 7.1. Estado compartilhado e tabela de servidores

`src.cluster.estado.EstadoServidor` é compartilhado pelos serviços FE e RM. O loop do
servidor fornece a mesma instância ao trocar de papel, após suspender o serviço
anterior. Seu lock reentrante protege clientes, acumuladores e membros.

`VisaoCluster.servidores` é a única tabela de `ID -> ativo`, incluindo os IDs
inativos. A visão também identifica época, revisão e FE. O ID é o inteiro
correspondente ao IPv4, por exemplo `int(ipaddress.IPv4Address(ip))`.
`visao.replicas` calcula os RMs ativos a partir dessa tabela, excluindo o FE.
`estado.servidores` é apenas um acesso à mesma tabela imutável, sem cópia armazenada;
`estado.servidores_ativos` inclui o FE entre os ativos.

`estado.instalar_visao(visao, origem=None)` instala a tabela e sua versão juntas.
Ignora versões antigas, aceita repetições idênticas e rejeita conflitos na mesma
versão. IDs conhecidos omitidos pela nova visão são preservados como inativos.
O receptor valida o IP de origem contra o ID do FE anunciado. O anel consulta
todos os IDs conhecidos, inclusive inativos, para procurar os nós que respondem.

Novos IDs vêm da descoberta, da tabela propagada ou da visão inicial fornecida
pelo coordenador após descoberta/recuperação. Respostas de operação e NACKs de
servidores desconhecidos não criam entradas. Um servidor inativo só volta a votar
após uma nova descoberta; uma resposta atrasada não o reativa.

`snapshot()` copia sequência, soma global e último resultado por `(IP, porta, UUID)`.
Não guarda histórico. `instalar(snapshot)` valida o prefixo e impede perder
resultados confirmados. A tabela de servidores é transferida separadamente com
sua visão; a soma sozinha não recupera a deduplicação dos pedidos.

### 7.2. Respostas, timeout e recuperação

Cada operação tem um prazo absoluto, iniciado no primeiro envio e definido por
`SD_FE_RESPOSTA_S` (50 ms). Retransmissões e votos repetidos não renovam esse prazo.
Uma falha local de envio não inicia a contagem de ausência dos RMs. O intervalo
de reenvio é definido separadamente por `SD_RETRANSMISSAO_S`.

Antes do prazo, o FE espera todos os participantes, mesmo que já tenha maioria.
No timeout, marca como inativos os RMs sem resposta, recalcula a maioria entre os
remanescentes e propaga a tabela completa com nova revisão. Não inicia eleição.
Conserva os votos já recebidos dos sobreviventes para a mesma operação e só
confirma após a publicação da topologia. Respostas de revisões antigas são
ignoradas; sequências, sessões, IDs e valores dos pedidos permanecem iguais.

O número de respostas recebidas não é o número mínimo de votos concordantes.
A maioria continua sendo `quantidade_de_RMs_ativos // 2 + 1`, recalculada após
a remoção dos ausentes. O FE não participa como réplica.

Respostas divergentes não são ausência. O FE só confirma se houver maioria
concordante; sem concordância, mantém a operação pendente. Um NACK solicita o
prefixo confirmado completo, não vale como voto nem renova o prazo de resposta.
Após mudança de visão, pedidos ainda incompletos são retransmitidos e recebem
novo prazo no primeiro envio dessa revisão. O RM deve repetir o resultado
da sequência já aplicada sem somar novamente.

Essa política segue o esclarecimento repassado ao grupo em 19/11: a contagem de
falhas consecutivas se aplica ao heartbeat e à redescoberta do cliente. Para
respostas às operações, o FE atualiza os ativos ao vencer o prazo individual.
Os prazos do FE são fixos e configuráveis; estimativa de RTT e calibração na rede
do laboratório ainda não foram implementadas nesta parte. O heartbeat pertence
ao serviço de eleição e seus parâmetros precisam ser validados com o Víctor.
`ConfigFrontend` usa `timeout_resposta`/`SD_FE_RESPOSTA_S`; o antigo `timeout_rm`
foi removido, e `SD_TIMEOUT_RM_S` não controla mais as operações do FE.

Para ingresso/retorno, a descoberta chama `fe.preparar_replica(id)`. O FE envia
o estado confirmado ao RM por unicast e publica a nova visão com esse RM ativo.
Não espera uma confirmação adicional de sincronização. Uma descoberta repetida
reenvia estado e visão, sem criar outro registro nem avançar a revisão se o RM
já estiver ativo. Falha local ao enviar o estado não admite o novo membro.

O RM só conclui a descoberta quando recebeu estado e visão da mesma versão e
origem, em qualquer ordem. Se faltar um deles, repete a descoberta. Essa política
segue a simplificação combinada pelo grupo; o envio local bem-sucedido não prova
a instalação remota. O processamento do RM deve aguardar o término da descoberta.

Sem RMs, o FE permanece ativo, responde à descoberta de clientes e repete ACKs
já confirmados. Não admite novas somas nem confirma pedidos pendentes sem votos;
essas operações aguardam uma réplica sincronizada.

### 7.3. Ligação à descoberta, FSM e transporte

A integração com o loop de `servidor.py` ainda precisa ser conectada. O loop
encaminhará as mensagens ao serviço escolhido pela FSM. Deve haver um único
receptor por socket; FE e heartbeat não devem disputar o recebimento do mesmo canal.

| Chamada | Uso pelo coordenador/receptor |
|---|---|
| `ativar(visao, estado_recuperado=None)` | Ativa após descoberta/eleição e recuperação; sem snapshot explícito, usa o estado compartilhado. |
| `suspender()` | Interrompe o serviço anterior e aguarda as threads antes de trocar o papel. |
| `receber_requisicao(cliente, sessao, id_req, valor)` | Admite pedido decodificado, sem esperar respostas na thread de recepção. |
| `receber_resposta(resposta)` | Recebe voto de RM com origem validada. |
| `verificar_timeouts()` | Atualiza ausentes e repete publicação pendente; também é chamado pelos trabalhadores. |
| `preparar_replica(id)` | Envia estado ao RM e publica a visão com ele ativo, sem confirmação extra. |
| `informar_membro('falha', id)` | Permite ao nó notificar remoção explicitamente. |
| `receber_nack(id, seq, epoca, visao)` | Envia prefixo confirmado completo, incluindo deduplicação. |
| `estado.instalar_visao(visao, origem=None)` | Instala a visão completa recebida de um FE cuja origem foi validada. |

`TransporteFrontendUDP(socket_clientes, enviar_operacao, enviar_estado,
propagar_topologia)` mantém o formato dos pacotes de clientes. Os callbacks do
cluster recebem `operacao`, `(id, visao, snapshot)` e `visao`, respectivamente.
A tabela com todos os IDs e flags já pertence à visão.

`enviar_estado_unicast(socket, endereco_de)` monta o callback de transferência de
estado; `propagar_por_multicast(socket, destino)` monta o de topologia.
`enviar_operacao_multicast(socket, destino)` monta o envio de operações, usando
`pack_operacao` e a simulação de perda de `make_sender`. O nó configura o socket
e a interface multicast; o FE controla os reenvios, mantendo a mesma operação.
Estado e topologia continuam sendo mensagens separadas. `DESCOBERTA_FE_ACK`
passa a transportar IDs e flags, no mesmo formato de tabela de `TOPOLOGIA`.
Todos os processos do cluster precisam usar essa versão do protocolo juntos.

Os callbacks devem retornar rapidamente e não chamar mudanças de papel ou membros
de forma reentrante. Rede, escrita e espera não mantêm o lock do estado. Falha local
ao publicar a tabela bloqueia admissões e confirmações até o reenvio. A entrega
multicast da topologia não exige ACK dos RMs; concluir um callback não prova
que os demais nós receberam o pacote.

O receptor chama `encaminhar_cluster(descoberta_fe, dados, origem)` para cada
datagrama do canal do FE. A função encaminha descoberta, `RESPOSTA` e `NACK`.
Votos e NACKs precisam declarar o ID correspondente ao IPv4 de origem; membro,
época, visão e sequência são verificados pelos métodos do FE. Essa conferência
não é autenticação criptográfica. Heartbeats e mensagens do anel continuam com
seus serviços próprios.

Para conectar a replicação, o RM usa os formatos que já existem no protocolo:

| Mensagem | Campos após o tipo | Responsabilidade do RM |
|---|---|---|
| `OPERACAO` | época, visão, sequência, endereço do cliente, sessão, ID do pedido, valor | Aplicar na ordem global, preservando a deduplicação. |
| `RESPOSTA` | época, visão, sequência, ID da réplica, contagem, soma | Responder ao endereço de origem da operação com o resultado daquela sequência, inclusive nos reenvios. |
| `NACK` | ID da réplica, última sequência aplicada, época, visão | Solicitar ao FE o prefixo confirmado quando precisar recuperar o estado. |

O FE responde ao NACK com `ESTADO`, contendo soma, sequência e último resultado
por sessão. O RM instala esse estado e continua a partir dele; o NACK não conta
como voto. Os codecs de operação, resposta e NACK não mudaram nesta integração.
O adaptador está pronto para o receptor do nó; os scripts finais ainda precisam
instanciar esses callbacks e encaminhar os datagramas.

### 7.4. Execução, validação e pendências

Seguindo a organização em módulos, execute na raiz do repositório:

```bash
python3 -m src.servidor 4000
python3 -m src.cliente 4000 127.0.0.1
python3 -m src.testes.teste_cluster --udp
```

`servidor.py` ainda executa a Parte 1. As réplicas que calculam somas nos testes
do FE são simuladas. A suíte cobre espera por todos os RMs, prazo absoluto,
remoção e retorno, divergências, deduplicação, concorrência e redescoberta do cliente.

Com `--udp`, também testa a descoberta real entre FE e RM, transferência de estado,
repetição após perda de um dos pacotes e chegada da topologia antes do estado.
O anel real é testado em unicast local, elegendo o maior IP que responde,
consultando um ID marcado como inativo e elegendo o único sobrevivente.
O transporte também é testado com cliente e RM simulado comunicando por UDP:
pedido duplicado, operação/resposta perdida, recuperação por NACK preservando a
deduplicação e voto com IP incompatível. Um teste adicional envia uma operação
por multicast real em loopback. Em 22/11/2026, os 105 testes passaram no Windows.

A main já contém descoberta, heartbeat, anel e os codecs de estado/topologia.
Ainda falta conectá-los à FSM no programa principal e à replicação de somas.
O exemplo manual `test/eleicao/test_anel.py` usa serviços FE/RM simplificados;
não demonstra a soma replicada com clientes durante a troca de líder.
Os testes locais não validam multicast no laboratório, tempos de detecção por
heartbeat nem a recuperação completa do serviço após queda do FE. A demonstração
Linux com todos os serviços integrados permanece necessária.

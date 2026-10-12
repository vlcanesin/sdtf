# Serviço Distribuído de Soma sobre UDP

**INF01085 -- Trabalho Prático, Parte 1**

Implementação de um serviço distribuído de soma utilizando Python 3 e
UDP, sem bibliotecas externas. Testado em Linux.

## 1. Estrutura do projeto

  -----------------------------------------------------------------------
  Arquivo                             Responsabilidade
  ----------------------------------- -----------------------------------
  `servidor.py`                       Inicializa o servidor, recebe
                                      mensagens UDP e encaminha cada
                                      mensagem ao serviço correspondente.

  `cliente.py`                        Coordena a entrada dos números, a
                                      descoberta do servidor e o envio
                                      das requisições de soma.

  `protocolo.py`                      Define os tipos, os formatos
                                      binários e as funções de
                                      codificação e decodificação das
                                      mensagens. Também permite simular
                                      perdas de pacotes.

  `descoberta.py`                     Implementa a descoberta do servidor
                                      por broadcast e a resposta de
                                      confirmação enviada ao cliente.

  `processamento.py`                  Gerencia o processamento das
                                      requisições, os ACKs, as
                                      retransmissões e o estado dos
                                      clientes e dos acumuladores do
                                      servidor.

  `interface.py`                      Exibe os eventos do cliente e do
                                      servidor por meio de uma thread
                                      dedicada à escrita no terminal.

  `teste_local.py`                    Executa um teste automatizado com
                                      um servidor e vários clientes,
                                      comparando a soma obtida com a
                                      esperada.
  -----------------------------------------------------------------------

## 2. Requisitos

-   Python 3.
-   Terminal com acesso à pasta do projeto.
-   Rede que permita comunicação UDP entre os clientes e o servidor,
    quando executados em máquinas diferentes.
-   `uv`, para criar e gerenciar o ambiente virtual.

Todos os módulos do projeto utilizam exclusivamente a biblioteca padrão
do Python. O projeto foi testado em Linux.

## 3. Configuração do ambiente com `uv`

Execute os comandos desta seção na pasta `src` do projeto, onde estão os
arquivos `.py`.

### 3.1. Instalar o `uv`

Se o `uv` ainda não estiver instalado, escolha o comando correspondente
ao seu sistema operacional.

**macOS / Linux**

``` bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

**Windows (PowerShell)**

``` powershell
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
```

Após a instalação, pode ser necessário abrir um novo terminal para que o
comando `uv` fique disponível.

### 3.2. Criar o ambiente virtual

Na pasta do projeto, execute:

``` bash
uv venv
```

Isso cria um ambiente virtual chamado `.venv`.

Para especificar uma versão do Python, por exemplo, Python 3.12:

``` bash
uv venv --python 3.12
```

### 3.3. Ativar o ambiente virtual

Escolha o comando correspondente ao sistema operacional e ao terminal
utilizado.

**macOS / Linux (bash ou zsh)**

``` bash
source .venv/bin/activate
```

**Windows (PowerShell)**

``` powershell
.venv\Scripts\Activate.ps1
```

**Windows (Prompt de Comando --- CMD)**

``` cmd
.venv\Scripts\activate.bat
```

Após a ativação, o terminal geralmente exibirá `(.venv)` antes do
caminho atual.

### 3.4. Desativar o ambiente virtual

Quando terminar de trabalhar no projeto, execute:

``` bash
deactivate
```

**Observação:** como o projeto utiliza apenas a biblioteca padrão do
Python, não é necessário instalar dependências adicionais. O ambiente
virtual serve para isolar o ambiente Python do projeto.

## 4. Como executar

Os comandos abaixo pressupõem que o ambiente virtual esteja ativado. Se
não estiver usando um ambiente virtual, você pode executar os programas
com `python3` no macOS/Linux ou com `python` no Windows, conforme a
instalação disponível.

### 4.1. Servidor

Em uma máquina que atuará como servidora, execute:

``` bash
python servidor.py 4000
```

Em macOS/Linux, também é possível usar:

``` bash
python3 servidor.py 4000
```

O argumento `4000` representa a porta UDP utilizada pelo serviço. É
possível escolher outra porta disponível, desde que ela seja utilizada
pelos clientes correspondentes.

O servidor permanece ativo, aguardando mensagens de descoberta e
requisições dos clientes.

### 4.2. Cliente

Em cada máquina cliente, execute:

``` bash
python cliente.py 4000
```

Em macOS/Linux, também é possível usar:

``` bash
python3 cliente.py 4000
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

### 4.3. Execução na mesma máquina

Abra dois terminais e ative o ambiente virtual em ambos.

No primeiro terminal, inicie o servidor:

``` bash
python servidor.py 4000
```

No segundo terminal, inicie o cliente informando o endereço de loopback:

``` bash
python cliente.py 4000 127.0.0.1
```

O segundo argumento é opcional e define o endereço usado na descoberta.
Ele é útil para testes locais, pois substitui o broadcast padrão
`255.255.255.255`.

### 4.4. Entrada redirecionada

Também é possível enviar números a partir de um comando ou arquivo, sem
digitá-los manualmente. Por exemplo, em ambientes com o comando `seq`:

``` bash
seq 1 1000000 | python cliente.py 4000
```

Nesse exemplo, o cliente lê os números de 1 a 1.000.000 e os envia
sequencialmente ao servidor.

## 5. Testes e configurações

### 5.1. Teste automatizado

O arquivo `teste_local.py` inicia um servidor e vários clientes na mesma
máquina, gera números aleatórios e verifica se a soma registrada pelo
servidor corresponde à soma esperada.

Execute os testes em um terminal, sem iniciar outro servidor manualmente
na mesma porta escolhida pelo teste.

**Teste padrão**

``` bash
python teste_local.py
```

Utiliza 4 clientes, com 500 requisições por cliente e sem perda
simulada.

**Personalizar clientes e requisições**

``` bash
python teste_local.py 4 500
```

Os argumentos representam:

1.  Quantidade de clientes.
2.  Número de requisições por cliente.

**Teste com perda simulada de pacotes**

``` bash
python teste_local.py 4 500 0.2
```

O terceiro argumento define a fração de perda simulada: `0.2`
corresponde a 20%.

Ao final, o programa exibe a quantidade total de requisições, o tempo de
execução, a taxa de requisições por segundo, as duplicatas registradas e
a comparação entre as somas. Retorna código de saída `0` se o teste
passar ou `1` se falhar.

### 5.2. Variáveis de ambiente

As variáveis abaixo são opcionais e permitem configurar o comportamento
do cliente e dos testes.

  -----------------------------------------------------------------------
  Variável                Função                  Padrão
  ----------------------- ----------------------- -----------------------
  `SD_TIMEOUT_MS`         Define o tempo de       `10`
                          espera do cliente por   
                          uma resposta, em        
                          milissegundos. Após o   
                          timeout, a requisição é 
                          reenviada.              

  `SD_LOSS`               Define a fração de      `0`
                          pacotes descartados     
                          artificialmente durante 
                          o envio, para testar a  
                          tolerância a perdas.    
  -----------------------------------------------------------------------

**Configurar um timeout de 50 milissegundos** (exemplo para
macOS/Linux):

``` bash
SD_TIMEOUT_MS=50 python3 cliente.py 4000 127.0.0.1
```

**Simular 20% de perda de pacotes no teste automatizado:**

``` bash
python teste_local.py 4 500 0.2
```

A simulação de perdas é destinada a testes. Sem `SD_LOSS` configurada, o
envio utiliza diretamente o método `sendto` do socket.

## 6. Detalhes da implementação

Esta seção descreve a organização interna dos módulos, incluindo suas
principais funções, classes, threads e mecanismos de comunicação. Os
detalhes de cada arquivo podem ser ampliados pelos responsáveis por sua
implementação.

### 6.1. Cliente (`cliente.py`)

O cliente recebe números digitados pelo usuário e os encaminha ao servidor
para que sejam somados. A implementação separa a leitura da entrada do
processamento das requisições, usa UDP para a comunicação entre cliente e
servidor e delega a lógica do protocolo ao módulo `processamento.py`.

#### (A) Implementação do subserviço e justificativas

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

### 6.2. Descoberta (`descoberta.py`)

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

### 6.3. Interface (`interface.py`)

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

## 7. Decisões de projeto

### 7.1. Garantia de processamento exatamente uma vez

Cada cliente possui um identificador sequencial de requisição. O
servidor processa apenas a requisição cujo ID seja igual ao último ID
processado mais um. Mensagens duplicadas ou fora de ordem não alteram os
acumuladores e recebem um ACK com o último ID processado.

Essa garantia vale durante a execução do servidor, enquanto seu estado
permanece em memória.

### 7.2. Comunicação stop-and-wait

O cliente envia uma requisição e aguarda o ACK correspondente antes de
enviar a próxima. Se ocorrer um timeout, ele retransmite a mesma
mensagem. ACKs antigos são ignorados para evitar que respostas atrasadas
sejam confundidas com a confirmação atual.

### 7.3. Soma de 64 bits sem sinal

A soma é limitada a 64 bits por meio de uma máscara equivalente a:

``` python
& (2**64 - 1)
```

Quando o resultado ultrapassa o limite de um inteiro sem sinal de 64
bits, os bits excedentes são descartados.

### 7.4. Identificação dos clientes

O servidor identifica cada cliente pelo par `(IP, porta de origem)`.
Isso permite distinguir vários clientes executados na mesma máquina. A
interface exibe apenas o endereço IP.

Uma nova mensagem de descoberta de um cliente já registrado não
reinicializa seu estado.

### 7.5. Concorrência e interface

O servidor utiliza um único loop de recepção de mensagens, mantendo uma
ordem de processamento. Um `Lock` protege o estado compartilhado,
permitindo maior segurança caso sejam introduzidas outras threads em
etapas futuras.

A escrita no terminal ocorre em uma thread dedicada, alimentada por uma
fila. As mensagens são agrupadas em lotes para reduzir operações de
escrita e evitar que a exibição atrase desnecessariamente o
processamento da rede.

### 7.6. Formato das mensagens

As mensagens são binárias, possuem tamanho fixo e utilizam `struct` com
ordenação *big-endian*. Isso permite validar e decodificar os pacotes de
forma direta.

Os tipos de mensagem são:

  ------------------------------------------------------------------------
  Mensagem                                      Tipo Conteúdo
  --------------------- ---------------------------- ---------------------
  `DESCOBERTA`                                     1 Solicitação de
                                                     descoberta do
                                                     servidor.

  `DESCOBERTA_ACK`                                 2 Confirmação da
                                                     descoberta.

  `REQUISICAO`                                     3 ID da requisição e
                                                     valor a somar.

  `ACK`                                            4 Último ID processado,
                                                     quantidade global de
                                                     requisições e soma
                                                     acumulada do cliente.
  ------------------------------------------------------------------------

### 7.7. Formato do timeout

A especificação não define completamente a mensagem de timeout do
cliente. Nesta implementação, a interface exibe `TIMEOUT!! resending`,
acompanhada do endereço do servidor, do ID da requisição e do valor
reenviado. Esse formato pode ser ajustado em `interface.py`, caso seja
necessário seguir um padrão específico exigido pelo trabalho.

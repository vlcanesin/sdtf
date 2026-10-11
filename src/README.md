# Serviço Distribuído de Soma sobre UDP

**INF01085 – Trabalho Prático, Parte 1**

Implementação de um serviço distribuído de soma utilizando Python 3 e UDP, sem bibliotecas externas. Testado em Linux.

## 1. Estrutura do projeto

| Arquivo | Responsabilidade |
|---|---|
| `servidor.py` | Inicializa o servidor, recebe mensagens UDP e encaminha cada mensagem ao serviço correspondente. |
| `cliente.py` | Lê os números digitados, localiza um servidor e envia as requisições de soma. |
| `protocolo.py` | Define os tipos, os formatos binários e as funções de codificação e decodificação das mensagens. Também permite simular perdas de pacotes. |
| `descoberta.py` | Implementa a descoberta do servidor por broadcast e a resposta de confirmação enviada ao cliente. |
| `processamento.py` | Gerencia o processamento das requisições, os ACKs, as retransmissões e o estado dos clientes e dos acumuladores do servidor. |
| `interface.py` | Exibe os eventos do cliente e do servidor por meio de uma thread dedicada à escrita no terminal. |
| `teste_local.py` | Executa um teste automatizado com um servidor e vários clientes, comparando a soma obtida com a esperada. |

## 2. Requisitos

- Python 3.
- Terminal com acesso à pasta do projeto.
- Rede que permita comunicação UDP entre os clientes e o servidor, quando executados em máquinas diferentes.
- `uv`, para criar e gerenciar o ambiente virtual.

Todos os módulos do projeto utilizam exclusivamente a biblioteca padrão do Python. O projeto foi testado em Linux.

## 3. Configuração do ambiente com `uv`

Execute os comandos desta seção na pasta `src` do projeto, onde estão os arquivos `.py`.

### 3.1. Instalar o `uv`

Se o `uv` ainda não estiver instalado, escolha o comando correspondente ao seu sistema operacional.

**macOS / Linux**
```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

**Windows (PowerShell)**
```powershell
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
```

Após a instalação, pode ser necessário abrir um novo terminal para que o comando `uv` fique disponível.

### 3.2. Criar o ambiente virtual

Na pasta do projeto, execute:

```bash
uv venv
```

Isso cria um ambiente virtual chamado `.venv`.

Para especificar uma versão do Python, por exemplo, Python 3.12:

```bash
uv venv --python 3.12
```

### 3.3. Ativar o ambiente virtual

Escolha o comando correspondente ao sistema operacional e ao terminal utilizado.

**macOS / Linux (bash ou zsh)**
```bash
source .venv/bin/activate
```

**Windows (PowerShell)**
```powershell
.venv\Scripts\Activate.ps1
```

**Windows (Prompt de Comando — CMD)**
```cmd
.venv\Scripts\activate.bat
```

Após a ativação, o terminal geralmente exibirá `(.venv)` antes do caminho atual.

### 3.4. Desativar o ambiente virtual

Quando terminar de trabalhar no projeto, execute:

```bash
deactivate
```

**Observação:** como o projeto utiliza apenas a biblioteca padrão do Python, não é necessário instalar dependências adicionais. O ambiente virtual serve para isolar o ambiente Python do projeto.

## 4. Como executar

Os comandos abaixo pressupõem que o ambiente virtual esteja ativado. Se não estiver usando um ambiente virtual, você pode executar os programas com `python3` no macOS/Linux ou com `python` no Windows, conforme a instalação disponível.

### 4.1. Servidor

Em uma máquina que atuará como servidora, execute:

```bash
python servidor.py 4000
```

Em macOS/Linux, também é possível usar:

```bash
python3 servidor.py 4000
```

O argumento `4000` representa a porta UDP utilizada pelo serviço. É possível escolher outra porta disponível, desde que ela seja utilizada pelos clientes correspondentes.

O servidor permanece ativo, aguardando mensagens de descoberta e requisições dos clientes.

### 4.2. Cliente

Em cada máquina cliente, execute:

```bash
python cliente.py 4000
```

Em macOS/Linux, também é possível usar:

```bash
python3 cliente.py 4000
```

O cliente utiliza a porta informada para localizar o servidor por broadcast. Para funcionar entre máquinas diferentes, elas devem ter conectividade de rede adequada, e o tráfego UDP e de broadcast precisa ser permitido pela configuração da rede.

Após encontrar o servidor, digite um número inteiro positivo por linha e pressione `Enter`. Cada número será enviado para processamento, e o cliente aguardará a confirmação antes de enviar o próximo.

- `Ctrl+C`: interrompe o cliente.
- `Ctrl+D` (macOS/Linux): encerra a entrada de dados e permite finalizar o processamento dos números já recebidos.
- `Ctrl+Z` e, em seguida, `Enter` (Windows/CMD): sinaliza o fim da entrada de dados.

### 4.3. Execução na mesma máquina

Abra dois terminais e ative o ambiente virtual em ambos.

No primeiro terminal, inicie o servidor:

```bash
python servidor.py 4000
```

No segundo terminal, inicie o cliente informando o endereço de loopback:

```bash
python cliente.py 4000 127.0.0.1
```

O segundo argumento é opcional e define o endereço usado na descoberta. Ele é útil para testes locais, pois substitui o broadcast padrão `255.255.255.255`.

### 4.4. Entrada redirecionada

Também é possível enviar números a partir de um comando ou arquivo, sem digitá-los manualmente. Por exemplo, em ambientes com o comando `seq`:

```bash
seq 1 1000000 | python cliente.py 4000
```

Nesse exemplo, o cliente lê os números de 1 a 1.000.000 e os envia sequencialmente ao servidor.

## 5. Teste automatizado

O arquivo `teste_local.py` inicia um servidor e vários clientes na mesma máquina, gera números aleatórios e verifica se a soma registrada pelo servidor corresponde à soma esperada.

Execute os testes em um terminal, sem iniciar outro servidor manualmente na mesma porta escolhida pelo teste.

### 5.1. Teste padrão

```bash
python teste_local.py
```

Utiliza 4 clientes, com 500 requisições por cliente e sem perda simulada.

### 5.2. Personalizar clientes e requisições

```bash
python teste_local.py 4 500
```

Os argumentos representam:

1. Quantidade de clientes.
2. Número de requisições por cliente.

### 5.3. Teste com perda simulada de pacotes

```bash
python teste_local.py 4 500 0.2
```

O terceiro argumento define a fração de perda simulada: `0.2` corresponde a 20%.

Ao final, o programa exibe a quantidade total de requisições, o tempo de execução, a taxa de requisições por segundo, as duplicatas registradas e a comparação entre as somas. Retorna código de saída `0` se o teste passar ou `1` se falhar.

### 5.4. Regressões de sessões

Na raiz do repositório, execute os testes determinísticos (sem rede):

```bash
python -m unittest discover -s test -p "test_sessoes.py" -v
```

Para testar o servidor real via UDP em loopback, incluindo o fechamento e a reabertura de um socket cliente na mesma porta:

```bash
python -m unittest discover -s test -p "test_sessoes_udp.py" -v
```

Esses testes verificam isolamento entre sessões, descoberta repetida, duplicatas atrasadas, ACKs de outra sessão, retransmissões e validação dos formatos. Os testes UDP precisam de permissão de comunicação local e encerram os servidores que iniciam.

## 6. Variáveis de ambiente

As variáveis abaixo são opcionais e permitem configurar o comportamento do cliente e dos testes.

| Variável | Função | Padrão |
|---|---|---|
| `SD_TIMEOUT_MS` | Define o tempo de espera do cliente por uma resposta, em milissegundos. Após o timeout, a requisição é reenviada. | `10` |
| `SD_LOSS` | Define a fração de pacotes descartados artificialmente durante o envio, para testar a tolerância a perdas. | `0` |

### Exemplos

Configurar um timeout de 50 milissegundos (exemplo para macOS/Linux):

```bash
SD_TIMEOUT_MS=50 python3 cliente.py 4000 127.0.0.1
```

Simular 20% de perda de pacotes no teste automatizado:

```bash
python teste_local.py 4 500 0.2
```

A simulação de perdas é destinada a testes. Sem `SD_LOSS` configurada, o envio utiliza diretamente o método `sendto` do socket.

## 7. Decisões de projeto

### 7.1. Garantia de processamento exatamente uma vez

Cada sessão de cliente possui um identificador sequencial de requisição. O servidor processa apenas a requisição cujo ID seja igual ao último ID processado mais um naquela sessão. Mensagens duplicadas ou fora de ordem não alteram os acumuladores e recebem um ACK com a sessão e o último ID processado.

Essa garantia vale durante a execução do servidor, enquanto seu estado permanece em memória.

### 7.2. Comunicação stop-and-wait

O cliente envia uma requisição e aguarda o ACK correspondente antes de enviar a próxima. Se ocorrer um timeout, ele retransmite a mesma mensagem. ACKs antigos são ignorados para evitar que respostas atrasadas sejam confundidas com a confirmação atual.

### 7.3. Soma de 64 bits sem sinal

A soma é limitada a 64 bits por meio de uma máscara, equivalente a:

```python
& (2**64 - 1)
```

Quando o resultado ultrapassa o limite de um inteiro sem sinal de 64 bits, os bits excedentes são descartados.

### 7.4. Identificação dos clientes

O servidor identifica cada cliente pela chave `(IP, porta de origem, sessão)`. O cliente gera um UUIDv4 com `uuid.uuid4()` uma única vez por execução e o inclui na descoberta e em todas as requisições. Retransmissões usam o mesmo UUID. As confirmações repetem a sessão, e o cliente ignora respostas de outras sessões. O identificador é um objeto `UUID` no código, serializado em 16 bytes com `UUID.bytes` e reconstruído com `UUID(bytes=...)` ao receber mensagens.

Isso permite iniciar uma nova sessão com ID de requisição 1 mesmo que o sistema operacional reutilize o IP e a porta de uma execução anterior. Por exemplo, a sessão A pode enviar ID 1 com valor 10, e a sessão B, no mesmo endereço, enviar ID 1 com valor 999: ambos são somados, resultando em 1009.

Uma descoberta repetida da mesma sessão não reinicializa seu estado. As sessões anteriores permanecem em memória para reconhecer duplicatas atrasadas; não há expiração automática. A soma e a contagem globais continuam compartilhadas entre todas as sessões. A interface normal exibe apenas o IP, e os logs de debug incluem a sessão.

O UUIDv4 ocupa 128 bits, dos quais 122 são aleatórios e os demais indicam a versão e a variante. Uma colisão de sessão no mesmo IP e porta ainda é teoricamente possível: a chance de dois UUIDv4 independentes coincidirem é `1 / 2^122`. O identificador não é um mecanismo de autenticação. Reiniciar o servidor ainda apaga todo o estado; esta mudança não implementa recuperação após falha do servidor.

### 7.5. Concorrência e interface

O servidor utiliza um único loop de recepção de mensagens, mantendo uma ordem de processamento. Um `Lock` protege o estado compartilhado, permitindo maior segurança caso sejam introduzidas outras threads em etapas futuras.

A escrita no terminal ocorre em uma thread dedicada, alimentada por uma fila. As mensagens são agrupadas em lotes para reduzir operações de escrita e evitar que a exibição atrase desnecessariamente o processamento da rede.

### 7.6. Formato das mensagens

As mensagens são binárias, possuem tamanho fixo e utilizam `struct` com ordenação *big-endian*. Isso permite validar e decodificar os pacotes de forma direta.

Os tipos de mensagem são:

| Mensagem | Tipo | Conteúdo após o tipo | Tamanho |
|---|---:|---|---:|
| `DESCOBERTA` | 1 | Sessão. | 17 bytes |
| `DESCOBERTA_ACK` | 2 | Sessão confirmada. | 17 bytes |
| `REQUISICAO` | 3 | Sessão, ID da requisição e valor a somar. | 33 bytes |
| `ACK` | 4 | Sessão, último ID processado e fotografia da contagem e da soma globais na última requisição processada dessa sessão. | 41 bytes |

O tipo ocupa 1 byte; a sessão ocupa 16 bytes; os campos numéricos restantes são inteiros sem sinal de 64 bits. O formato com UUID é incompatível tanto com o protocolo original sem sessão quanto com a versão intermediária de sessão de 64 bits: cliente e servidor devem ser atualizados juntos. Pacotes antigos são rejeitados pela validação de tamanho.

### 7.7. Formato do timeout

A especificação não define completamente a mensagem de timeout do cliente. Nesta implementação, a interface exibe `TIMEOUT!! resending`, acompanhada do endereço do servidor, do ID da requisição e do valor reenviado. Esse formato pode ser ajustado em `interface.py`, caso seja necessário seguir um padrão específico exigido pelo trabalho.

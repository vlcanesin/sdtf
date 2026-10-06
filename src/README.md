# Serviço distribuído de soma sobre UDP (INF01085 – Trabalho Prático, Parte 1)

Python 3 (somente biblioteca padrão), UDP puro. Testado em Linux.

## Estrutura

| Arquivo | Papel |
|---|---|
| `servidor.py` | Programa do servidor (`python3 servidor.py <porta>`) |
| `cliente.py` | Programa do cliente (`python3 cliente.py <porta>`) |
| `protocolo.py` | Formato binário das mensagens (DESCOBERTA, REQUISIÇÃO, ACK) |
| `descoberta.py` | Subserviço de Descoberta (broadcast no cliente, resposta unicast no servidor) |
| `processamento.py` | Subserviço de Processamento + tabelas do servidor (Tabela 1 e 2) |
| `interface.py` | Subserviço de Interface (thread de escrita em tela, formatos exigidos) |
| `teste_local.py` | Teste automático (inclui simulação de perda de pacotes) |

## Como executar (laboratório)

Na máquina servidora:

    python3 servidor.py 4000

Em cada estação cliente (mesmo segmento de rede):

    python3 cliente.py 4000

Depois digite um número inteiro positivo por linha e ENTER. Ctrl+C ou Ctrl+D encerram o cliente.

## Testando em uma única máquina

    python3 servidor.py 4000
    python3 cliente.py 4000 127.0.0.1     # 2º argumento opcional: endereço de descoberta

Teste automático (clientes × requisições; 3º argumento = fração de perda simulada):

    python3 teste_local.py 4 500
    python3 teste_local.py 4 500 0.2

Também funciona com entrada redirecionada: `seq 1 1000000 | python3 cliente.py 4000`.

## Variáveis de ambiente (opcionais)

* `SD_TIMEOUT_MS` – timeout do cliente em ms (padrão 10).
* `SD_LOSS` – fração de pacotes descartados no envio (só para testes de falha).

## Decisões de projeto

* **Exatamente uma vez:** o servidor só soma a requisição com id = `last_req + 1` do cliente;
  duplicatas e fora de ordem não alteram o acumulador e recebem ACK com o último id processado.
* **Cliente stop-and-wait:** só envia a próxima requisição após o ACK da atual; reenvia no timeout.
  ACKs com id antigo são ignorados (evita tempestade de retransmissões).
* **Soma em 64 bits sem sinal:** `& (2**64 - 1)`.
* **Clientes na tabela** são indexados por (IP, porta de origem), permitindo vários clientes na
  mesma máquina nos testes; a tela exibe apenas o IP. Um DESCOBERTA repetido não zera o cliente.
* **Servidor com loop único de recepção** (ordem total das requisições); a tabela é protegida
  por `Lock` para a Etapa 2. A escrita em tela fica em thread própria com fila, para o terminal
  não atrasar a recepção de pacotes.
* **Mensagens binárias de tamanho fixo** (`struct`) para parsing rápido.
* O formato da mensagem de timeout do cliente não está definido na especificação (texto cortado);
  usei `... id_req N value V TIMEOUT!! resending`. Ajuste em `interface.py` se necessário.

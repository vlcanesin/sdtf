# Frontend da Parte 2

## 1. Situação da implementação

O frontend está implementado como componente, com transporte substituível e
testes independentes. O adaptador externo usa o protocolo UDP da Parte 1.
**`python3 servidor.py 4000` ainda inicia o servidor da Parte 1.** A ligação ao
nó eleito depende dos módulos de comunicação, replicação, eleição e membros.
Não existe um comando de produção para iniciar um cluster completo nesta entrega.

O cliente já redescobre o servidor após três timeouts consecutivos. A CLI e os
pacotes externos continuam compatíveis com a Parte 1. O tipo binário de `NOVO_FE`
ainda não foi definido: existe um callback para reconhecê-lo quando o codec
do grupo estiver disponível. O caminho por timeout funciona sem esse aviso.

## 2. Fluxo e decisões

Na Parte 1, o servidor recebia e somava diretamente. Na Parte 2:

1. O cliente envia sessão, ID e valor ao frontend eleito.
2. `Frontend` atribui uma sequência global sob lock.
3. O transporte dissemina a operação às réplicas por multicast IP.
4. Cada réplica aplica as operações na ordem global e responde com seu resultado.
5. O frontend reúne votos de réplicas distintas com contagem e soma iguais.
6. As confirmações são consolidadas em ordem global e o ACK chega ao cliente.

O FE não calcula a soma como réplica e não vota. Ele guarda a soma confirmada
pelas réplicas e o último resultado de cada sessão. Uma retransmissão concluída
recebe o resultado guardado; uma retransmissão pendente mantém a mesma sequência.
Mesmo ID com outro valor é rejeitado. Requisições adiantadas recebem a última
confirmação da sessão; sessão desconhecida recebe ID zero nesse caso.

`EstadoRecuperado.seq` corresponde à quantidade de operações únicas aplicadas.
Como não há operações administrativas nesse espaço de sequência, `num_reqs == seq`.
O ID do cliente é independente da sequência global. A soma usa a semântica
unsigned de 64 bits nas réplicas; o frontend valida o intervalo das respostas.

## 3. Contratos para o grupo

Tipos públicos ficam em `src/frontend.py`, usam `UUID` no Python e não definem
um segundo formato binário. O codec deve preservar os 16 bytes da sessão.

| Tipo | Campos |
|---|---|
| `VisaoCluster` | `epoca`, `visao`, `frontend`, `replicas` (conjunto imutável de IDs). |
| `Operacao` | `epoca`, `visao`, `seq`, `cliente` (`IP`, porta), `sessao`, `id_req`, `valor`. |
| `RespostaReplica` | `epoca`, `visao`, `seq`, `replica`, `num_reqs`, `total_sum`. |
| `ResultadoCliente` | `id_req`, `valor`, `num_reqs`, `total_sum` da última operação dessa sessão. |
| `EstadoRecuperado` | `seq`, `total_sum`, `clientes`: `(IP, porta, UUID) -> ResultadoCliente`. |
| `ConfigFrontend` | `max_pendentes=64`, `retransmissao=0.050` segundos, `quorum=maioria`. |

IDs de nó são inteiros comparáveis derivados de IP, conforme proposta para eleição.
Época e visão são inteiros não negativos. Cada ativação deve avançar o par
`(epoca, visao)` em ordem lexicográfica. O FE não cria essas versões.

O transporte fornece quatro métodos:

```python
enviar_operacao(operacao)                  # multicast do cluster
enviar_ack(cliente, sessao, resultado)    # unicast ao cliente
enviar_descoberta(cliente, sessao)        # confirmação de descoberta
solicitar_recuperacao(replica, seq)       # encaminha pedido de sincronização
```

Os callbacks devem retornar em tempo limitado, sem esperar quórum, sem chamar
`ativar()`/`suspender()` reentrantemente e sem guardar o lock do nó enquanto
esperam o frontend. Erros de rede devem ser `OSError`; erros inesperados no
trabalhador suspendem novas admissões, geram `erro_fatal` e ficam em `fe.erros`.

`TransporteFrontendUDP` implementa os dois envios externos usando `protocolo.py`;
recebe callbacks de multicast e recuperação. O nó continua dono dos sockets.
O único receptor externo chama `encaminhar_cliente(fe, dados, origem)`.
O receptor do cluster valida formato, versão e correspondência entre origem
UDP e ID da réplica, depois chama `fe.receber_resposta(resposta)`.
Validar origem não constitui autenticação criptográfica; nós maliciosos estão
fora do modelo. Não entregar votos com IDs arbitrários vindos da rede.

### 3.1. Exemplo de ligação pelo nó

```python
from frontend import Frontend, ConfigFrontend, EstadoRecuperado, VisaoCluster
from interface import InterfaceFE
from transporte_frontend import TransporteFrontendUDP, encaminhar_cliente

ui = InterfaceFE()
ui.start()
transporte = TransporteFrontendUDP(socket_clientes,
                                  canal_cluster.enviar_operacao,
                                  replica.solicitar_recuperacao)
fe = Frontend(transporte, ui, ConfigFrontend())
# Estes dados são fornecidos pelo nó depois da eleição E da reconciliação.
fe.ativar(visao_instalada, estado_recuperado)
# No receptor externo: encaminhar_cliente(fe, dados, origem)
# No receptor do cluster: fe.receber_resposta(resposta_validada)
# Ao perder o papel: fe.suspender()
# Ao finalizar o nó: fe.suspender(); ui.stop(); fechar os sockets
```

Os nomes `canal_cluster`, `replica` e `socket_clientes` representam dependências
a fornecer pelos colegas; o exemplo não é um cluster executável. Réplicas não
devem responder à descoberta externa. O FE suspenso também não responde.
O coordenador precisa deixar os novos RMs sincronizados antes de instalá-los.

`receber_requisicao()` retorna `nova`, `pendente`, `concluida`, `fora_de_ordem`,
`conflito`, `ocupado`, `inativo`, `invalida` ou `sequencia_esgotada` para inspeção
local. Esses status não são novos pacotes na rede. O cliente recebe apenas ACKs
do protocolo existente; pedidos não admitidos serão retransmitidos por timeout.

## 4. Quórum, threads e mudança de papel

A regra provisória é `M // 2 + 1`, sem o frontend. A função pode ser substituída
em `ConfigFrontend`, mas mudar sua semântica exige revisar os testes de segurança.
Com zero réplicas, o frontend não aceita pedidos nem confirma descoberta.

A visão é imutável durante a ativação. `informar_membro('falha', id)` apenas
informa a interface: não remove votos nem diminui o quórum. Os outros eventos
são `ingresso` e `retorno`. Para mudar membros, o nó suspende, reconcilia e ativa
uma nova visão. Uma réplica divergente é excluída da votação daquela operação;
isso não reduz o número de votos necessários.

Há uma thread por pedido novo admitido, até 64 simultâneas. Duplicatas não criam
threads. Ao atingir o limite, o FE não atribui sequência; o cliente tenta depois.
Uma `Condition` protege estado e acorda trabalhadores quando chegam votos.
Prazos absolutos usam `time.monotonic()`, sem renovação por mensagens irrelevantes.
Operações aguardando um predecessor também são retransmitidas após o prazo.

Rede e interface ficam fora do lock do estado. Uma barreira separada de emissão
ordena os envios e impede emissões do papel antigo após `suspender()` retornar.
Ela pode aguardar um callback de transporte já iniciado; por isso os callbacks
devem ser curtos. A recepção de votos não depende dessa barreira.
`suspender()` aguarda os trabalhadores terminarem; não fecha sockets nem a UI.
O controle de ciclo de vida deve ser chamado pela coordenação do nó.

## 5. Recuperação e MSG_UPDATE

Preservamos a sugestão do grupo: recuperação sob demanda com
`MSG_UPDATE(seq_id, SUM)`, sem histórico ilimitado de operações. O frontend
delega essa recuperação; não transmite snapshots nem implementa a réplica.

**Sequência e soma não identificam os pedidos já aplicados.** A recuperação
precisa trazer também a tabela de sessões e seus últimos resultados. O estado
deve representar um prefixo completo e reconciliado, incluindo operações
aplicadas cujo ACK ao cliente se perdeu. Não basta escolher o maior número
de sequência entre respostas possivelmente inconsistentes.

`ativar()` verifica campos, contagem por sessão, resultado da última sequência,
versão e ausência de perda dos resultados locais confirmados. Isso verifica a
estrutura; a prova de que as réplicas concordam pertence ao protocolo do cluster.
`fe.estado()` contém somente o prefixo confirmado pelo FE e não substitui essa
reconciliação: uma réplica pode ter aplicado operações ainda sem quórum.

NACKs de operações ainda pendentes podem ser satisfeitos pelas retransmissões.
Lacunas fora dessa janela exigem recuperação. A admissão de uma réplica recuperada
e a autorização para substituir seu estado pertencem ao módulo de replicação.
Se dados forem divididos em vários datagramas, o colega deve assegurar recepção
completa e instalação atômica antes da ativação; não cabe todo snapshot em UDP.

## 6. Cliente e compatibilidade

`ProcessamentoCliente` aceita `redescobrir`, `max_timeouts`, `relogio` e
`aviso_novo_frontend`. O callback `redescobrir()` devolve `(IP, porta)` usando o
mesmo socket e UUID. `cliente.py` já fornece esse callback pela descoberta atual.

`aviso_novo_frontend(dados, origem)` deve reconhecer o pacote que Cami definir.
O resultado verdadeiro solicita descoberta, nunca altera diretamente o destino.
Também existe `avisar_novo_frontend()` para um evento encaminhado pelo nó.
O loop do cliente continua sendo o único receptor de seu socket. Não criar uma
segunda thread consumidora para o aviso. Reconhecimento no CLI ainda depende
do novo codec; redescoberta por timeout já está ativa.

`SD_TIMEOUT_MS` tem padrão 50 e `SD_REDESCOBERTA_TENTATIVAS`, padrão 3.
O endereço opcional da CLI continua sendo o destino da descoberta. Fixá-lo no
IP de um FE que caiu impede localizar outro IP; para o cluster usar descoberta
por broadcast ou um destino estável que o grupo definir.

O número de tentativas não é um prazo total para a retomada: a eleição e a
descoberta podem demorar. Sem frontend disponível, o cliente continua tentando.
EOF ainda aguarda os pedidos anteriores; `Ctrl+C` interrompe a execução.

## 7. Testes e limites da evidência

Os resultados executados e o ambiente estão em [VALIDACAO_FRONTEND.md](VALIDACAO_FRONTEND.md).

Na raiz, usando somente a biblioteca padrão:

```bash
python3 src/teste_cluster.py
python3 src/teste_cluster.py --udp
python3 -m unittest discover -s test -p 'test_*.py' -v
```

O primeiro comando usa transporte/relógio controlados e réplicas simuladas.
`--udp` acrescenta sockets reais em loopback e os testes UDP da Parte 1.
O simulador está somente em `test/`; não é uma alternativa à réplica do grupo.

Os testes verificam sequência concorrente, quórum concordante, duplicatas,
divergência, visão antiga, limite de concorrência, prazos, suspensão, snapshots
incompletos, aplicação parcial antes da promoção, recuperação, falta de quórum,
overflow, resultados intermediários e redescoberta sem repetir a soma.

O canal externo foi exercitado com UDP real; eleição, promoção e replicação
foram controladas pelo teste. Isso não demonstra multicast IP, partições,
eleição em anel, queda real por `kill -9`, nem desempenho com 10 milhões de pedidos.
O executor antigo `teste_local.py` inicia sua medição após alimentar os clientes;
não usar sua taxa como benchmark sem corrigir a medição e os limites de espera.

Validar depois no Linux: multicast entre máquinas, queda do FE e de RMs reais,
retorno, sucessão de falhas e instalação de snapshot. A disponibilidade depende
de réplicas suficientes e estado recuperável. Perder todas as cópias elimina a
garantia; época sozinha não resolve partições ou dois líderes concorrentes.

## 8. Relatório e apresentação

Nossa parte cobre frontend, adaptação do cliente e testes desses componentes.
Protocolo/configuração ficam com Cami; replicação com Vitor; membros, nó e eleição
com Víctor. A integração final depende dos quatro integrantes.

Uso de IA nesta etapa: apoio à análise do enunciado e anotações, proposta de
contratos, escrita do frontend/adaptador, alteração do cliente, testes,
documentação e revisão. O grupo deve revisar o código e dominar os mecanismos;
testes com simuladores não devem ser descritos como validação do cluster real.

Fala sugerida: “O frontend recebe cada pedido e atribui uma sequência global.
As réplicas calculam na mesma ordem. Quando uma maioria retorna o mesmo
resultado, o frontend confirma ao cliente. Se o frontend cair, eleição e
recuperação preparam outro nó; o cliente procura esse novo ponto de contato e
repete o mesmo pedido. A tabela de sessões impede somar novamente um pedido
que já havia sido aplicado.”

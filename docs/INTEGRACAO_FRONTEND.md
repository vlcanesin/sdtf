# Integração e comunicação da Parte 2

## 1. Base e divisão

Implementação iniciada em 13/11/2026 a partir de `b7c4c9d`, em
`feat/frontend-parte2`. Os contratos estão em [FRONTEND.md](FRONTEND.md).
Até a consulta desta entrega, o remoto contém somente `main` na base indicada.
Em 14/11/2026, Antonio solicitou publicar a branch e abrir um PR para revisão.
As mensagens ao grupo continuam como rascunhos para envio pelo próprio Antonio.

| Responsável | Alinhamento necessário |
|---|---|
| Cami | Codificação de operações/respostas, multicast IP, configuração, reconhecimento de NOVO_FE e validação da origem dos votos. |
| Vitor | Aplicação ordenada, deduplicação, resultado por sequência, recuperação com MSG_UPDATE e metadados completos. |
| Víctor | Época/visão, membros aptos, eleição, suspensão e ativação depois de reconciliar o estado. |
| Antonio | Frontend, cliente, contratos, testes e explicação desta parte. |

Arquivos compartilhados alterados: somente o trecho cliente de `processamento.py`,
a construção do cliente em `cliente.py`, eventos de frontend/novo destino em
`interface.py`, tratamento de ICMP na descoberta e correção do timeout/documentação
no README de `src`. `servidor.py` e `protocolo.py` permanecem como na Parte 1.
Não foi implementada a eleição ou replicação em nome dos colegas.

## 2. Registro de decisões

| Assunto | Proposta adotada localmente | Situação / responsável | Impacto de uma mudança |
|---|---|---|---|
| Quórum | Maioria da visão instalada, sem FE | Provisório, validar no grupo | Função configurável e testes de votação/visão. |
| Eleição | Anel por ID do IP | Confirmar com Víctor a anotação de maior seq_id | Contrato de promoção e testes integrados; eleição não está nesta contribuição. |
| Recuperação | MSG_UPDATE(seq_id, SUM) mais deduplicação complementar | Mensagem definida nas anotações; transporte/instalação a alinhar com Vitor e Cami | Snapshot, ativação e repetição de pedido após falha. |
| Versões | Par (época, visão), crescente por ativação | Proposta para Víctor/Cami | Tipos, filtro de votos e compatibilidade dos pacotes. |
| Transporte | Multicast IP real, um dono por socket | PDF e escolha de Antonio; integração com Cami | Adaptador e testes Linux. |
| Threads | Uma por pedido novo, máximo configurável de 64 | Implementado localmente | Capacidade, bloqueios e carga. |
| Falhas | Quedas/perdas/reordenação; sem partições ou nós maliciosos | Escopo escolhido por Antonio | Garantias, teste e relatório. |
| Cliente | 50 ms e redescoberta após 3 timeouts | Provisório e configurável | Medição Linux e testes de prazos. |
| Histórico | Pendências e último resultado por sessão | Implementado; sem histórico ilimitado | Recuperação de lacunas deve vir do cluster. |

Nenhuma proposta desta tabela deve ser apresentada como aprovação do professor
quando não houve confirmação. O ponto “aplica localmente” do diagrama foi
interpretado como consolidar o resultado, pois o texto exclui o FE das réplicas.

## 3. Procedimento a cada entrega

1. Consultar `git status`, executar `git fetch origin` e comparar a base com as
   branches remotas. Fazer isso no início, antes de etapa dependente, ao concluir
   um lote, antes de preparar commits e imediatamente antes do push aprovado.
2. Examinar protocolo, configuração, processamento, descoberta, interface, nó,
   eleição, membros e testes que mudaram. Não fazer pull cego sobre alterações.
3. Registrar contratos afetados e alinhar semântica antes de resolver conflitos.
4. Preservar trabalho local em stash identificado, incluindo arquivos novos,
   quando necessário. Nunca incluir referências pessoais ignoradas (`stash -a`).
   Não criar commit temporário sem aprovação. Manter o stash até conferir a
   reaplicação e os testes. Não usar `reset --hard` ou escolha global ours/theirs.
5. Integrar avanço linear com fast-forward. Se a história divergir, preparar a
   resolução na branch sem publicar; qualquer commit de merge requer aprovação.
   Não reescrever histórico publicado nem usar force push.
6. Ajustar primeiro o adaptador, atualizar contratos e executar regressões e
   testes afetados. Uma divergência de semântica não se resolve apenas renomeando campos.
7. Apresentar diff, base, resultados, pendências e proposta de commit.

Se os colegas terminarem primeiro, seus contratos publicados serão inspecionados
e comparados, preservando as invariantes de correção. Se nossa parte terminar
primeiro, publicar somente após aprovação, preferencialmente nesta branch, com
simuladores identificados como testes e dependências reais documentadas.

Se o remoto avançar após a aprovação, comparar e testar de novo. Mudanças
materiais no código ou contrato aprovado exigem nova revisão. Publicar em `main`
exige aprovação para esse destino. Não há automação contínua consultando o remoto;
o procedimento é aplicado enquanto esta tarefa estiver em execução e nas retomadas.

## 4. Mensagens prontas para Antonio enviar

### Grupo comum — situação atual, antes de publicar

Pessoal, implementei localmente o frontend e a adaptação do cliente, ainda sem
commit/push. A lógica está separada do transporte: sequencia os pedidos, evita
duplicatas e aguarda respostas concordantes de uma maioria das réplicas. Os
testes usam réplicas e promoção simuladas; há também UDP real entre cliente e
frontend. Ainda precisamos ligar multicast, replicação e eleição de vocês.
Quero alinhar os contratos antes da integração. Avisem quando publicarem mudanças
nessas interfaces para ajustarmos código e testes juntos.

### Cami — comunicação

Cami, proponho que a operação leve época, visão, sequência global, endereço do
cliente, sessão, ID e valor. A resposta identifica a réplica e traz sequência,
contagem e soma. O FE já recebe esses objetos sem depender da codificação.
Preciso ligar teu multicast e combinar o reconhecimento de NOVO_FE. O receptor
do cluster deve validar a origem do voto e encaminhá-lo ao FE; não vamos ter
dois leitores no mesmo socket. Os formatos cliente-servidor da Parte 1 foram
preservados. Podemos conferir nomes e campos antes de integrar?

### Vitor — replicação

Vitor, o FE atribui sequência e espera maioria com o mesmo resultado. Preciso
que cada resposta corresponda à sequência aplicada, inclusive na retransmissão.
Mantive a proposta de MSG_UPDATE(seq_id, SUM) sob demanda, mas precisamos recuperar
também a tabela de sessões e seus últimos resultados: só soma e sequência não
evitam repetir uma soma após perder o ACK e trocar de FE. Minha ativação exige
esse estado completo. Vamos alinhar aplicação parcial, lacunas e o instante em
que a recuperação fica pronta? Alterei somente a classe cliente em processamento.py.

### Víctor — eleição e membros

Víctor, preciso receber a visão instalada, a época e os eventos de ativar e
suspender o frontend. Uma suspeita só gera evento; não diminui o quórum de um
pedido em andamento. A mudança exige suspender e reconciliar antes de ativar.
Por enquanto assumi anel por ID do IP, mas precisamos confirmar a anotação de
eleger o maior seq_id. Não implementei eleição. O cliente já redescobre por
timeout; o aviso de novo FE será ligado quando o pacote estiver definido.

### Depois de publicar — preencher com dados verificados

Pessoal, publiquei [branch/commit aprovado]. Estão prontos [itens] e passaram
[testes executados]. Contratos e exemplo de ligação estão em docs/FRONTEND.md.
Ainda depende de [integrações]. Os simuladores não substituem o cluster real.
Avisem antes de mudar os campos ou eventos compartilhados para atualizarmos
implementação e testes juntos.

Não enviar esta última mensagem antes de existir uma publicação verificada.

## 5. Commits sugeridos

Os testes acompanham o comportamento que protegem; evitar commits que deixem
imports quebrados ou dependam de arquivos ainda não incluídos.

1. `feat(frontend): adiciona sequenciamento quorum e contratos testados`
   — núcleo, adaptador externo e testes de frontend/simulador.
2. `feat(cliente): redescobre frontend preservando requisicoes pendentes`
   — cliente, tratamento de ICMP, eventos e testes de failover UDP.
3. `docs(frontend): registra contratos integracao e roteiro de apresentacao`
   — documentos, README, executor de testes e evidências.

O commit `feat(integracao): conecta frontend aos modulos do cluster` ficará para
quando esses módulos existirem e tiverem sido testados em conjunto. Não atribuir
esse nome à integração com simuladores.

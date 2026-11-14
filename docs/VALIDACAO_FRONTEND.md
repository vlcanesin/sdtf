# Evidências de validação do frontend

Data: 13/11/2026. Base: `b7c4c9d`. Branch local: `feat/frontend-parte2`.
Este registro descreve a validação inicial, anterior à publicação.
Em 14/11/2026, Antonio solicitou a abertura do PR, autorizando os commits e a
publicação da branch. A suíte foi repetida: 56 testes passaram em 5,399 segundos.

## Ambiente e comandos

- Windows 11, versão reportada pelo Python: `10.0.26200-SP0`.
- Python 3.14.3, distribuição MSYS2/UCRT, AMD64, GCC 15.2.0.
- Biblioteca padrão; testes UDP executados com permissão de comunicação local.
- Modelo de CPU e memória não coletados: a consulta CIM não estava disponível
  neste ambiente. Completar esses dados no relatório do teste final em Linux.

```bash
python3 src/teste_cluster.py --udp
```

Resultado final desta execução: **56 testes passaram em 4,347 segundos**.
Esse tempo é duração da suíte, não throughput do serviço nem benchmark de carga.

| Grupo | Quantidade | Evidência |
|---|---:|---|
| Frontend com transporte controlado | 27 | Concorrência, quórum, duplicatas, ordem, visões, recuperação, prazos e encerramento. |
| Réplicas simuladas | 6 | Prefixos e overflow, perdas, reordenação, retorno, promoção e falhas sucessivas controladas. |
| Cliente com relógio/rede controlados | 6 | Redescoberta, aviso, preservação do pedido, ICMP e prazo absoluto. |
| Sessões da Parte 1, sem rede | 12 | Formatos, isolamento, retransmissões, deduplicação e soma. |
| Frontend com UDP real externo | 2 | Mudança de endpoint antes da aplicação e depois do quórum, com ACK perdido. |
| Sessões da Parte 1, UDP real | 3 | Cliente executável, UUID nas retransmissões e reutilização de porta. |

Os testes UDP do frontend usam dois endpoints locais, um socket de cliente
preservado e réplicas simuladas. A promoção é comandada pelo teste, não por um
algoritmo de eleição. Verificam retomada sem duplicar a soma, preservando sessão,
porta do cliente e ID. Não equivalem a matar processos do cluster por `kill -9`.

Também foram verificados: sintaxe dos arquivos Python, `git diff --check` e
preservação das classes de estado e processamento do servidor em `processamento.py`.
As referências pessoais continuam ignoradas pelo Git.

## Remoto e pendências

O remoto foi consultado no início, após os primeiros testes e na revisão final.
Não havia commits novos além de `b7c4c9d`, nem branches publicadas da Parte 2.
Nenhum conflito de merge precisou ser resolvido nesta entrega.

Pendências de integração: codec e multicast IP de Cami, replicação e instalação
de estado de Vitor, eleição/membros/nó de Víctor e ligação do aviso NOVO_FE.
Pendências de ambiente: Linux do laboratório, rede física e carga progressiva.
Não foram executados 10 milhões de pedidos, nem verificados limites de desempenho.
O executor antigo não foi alterado nem usado como benchmark.

Após qualquer mudança de contrato ou integração, atualizar este documento com
os novos resultados. Não reutilizar estes números como prova de uma versão futura.

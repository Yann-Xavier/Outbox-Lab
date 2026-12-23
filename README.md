# Outbox Lab

O banco confirmou a gravação do evento, mas o processo caiu antes de avisar o próximo sistema. Quando voltar, como ele vai saber o que ainda precisa enviar?

Este laboratório demonstra o padrão **Transactional Outbox** com Python e SQLite. O evento e a intenção de entrega são gravados na mesma transação. Depois, um worker consulta a outbox e marca cada entrega como concluída quando o envio retorna com sucesso.

## Como funciona

1. `record()` insere o evento em `events` e a entrega pendente em `outbox`. Se a segunda gravação falhar, a transação desfaz a primeira.
2. `dispatch()` consulta as pendências no início da execução e tenta cada uma uma vez. Eventos novos ficam para a próxima chamada.
3. O receptor confirma com `True` ou, por compatibilidade, com `None` (inclui funções sem retorno explícito). Qualquer outro retorno, inclusive `False`, gera `ValueError`. O adaptador deve lançar uma exceção quando o resultado for incerto.
4. Se o receptor falhar, a entrega fica pendente. O worker continua com os eventos independentes, confirma cada sucesso separadamente e relança a primeira exceção ao final. Um erro do próprio banco interrompe a execução.

## Mudanças na v1.1

Use Python 3.11 ou superior e um banco em arquivo local. O ID deve ser uma string com pelo menos um caractere que não seja espaço em branco. Bancos existentes não são recriados. IDs inválidos antigos ficam pendentes para inspeção, sem envio.

O worker reserva um arquivo SQLite auxiliar ao lado do banco, com sufixo `.dispatch.sqlite`. Se outro despacho já o reservou, a chamada concorrente retorna sem enviar. O fechamento da conexão libera a reserva, mesmo se o arquivo continuar no disco. Não remova o arquivo durante o uso. Todos os workers devem usar o mesmo caminho e ter permissão de escrita na pasta.

## Como executar

Na pasta que contém `lab.py` e `test_lab.py`, rode o comando abaixo com Python 3. O projeto usa apenas a biblioteca padrão.

```bash
python -m unittest -v
```

| Cenário | O que o teste verifica |
| --- | --- |
| Processo cai antes do envio | Um processo filho grava o evento e termina com `os._exit`. Outro processo encontra a entrega pendente e envia uma vez. |
| Processo cai depois do envio | O processo filho envia e termina antes de marcar a entrega. A entrega continua pendente e o próximo despacho envia o mesmo ID de novo. |
| Confirmação perdida após o recebimento | O receptor recebe o evento e lança timeout. O mesmo ID é enviado duas vezes. O teste não deduplica: ele mostra que o reenvio acontece. |
| Falha ao gravar a outbox | O banco desfaz a gravação do evento. |
| ID inválido | Nenhuma gravação nova. Um ID nulo legado não é enviado nem apagado. |
| Retorno inválido | A entrega permanece pendente até uma confirmação válida. |
| Timeout persistente de A | B é entregue uma vez enquanto A permanece pendente. |
| Despachos sobrepostos | Um despacho reentrante ou em outro processo não reenvia A. O segundo processo ainda pode registrar B. |

## v1.1 in English

Run `python -m unittest -v` with Python 3.11+ on a local filesystem. Use nonblank string IDs. The sender must return `True` or `None` on success and raise on uncertainty. Other results count as errors. Independent events proceed before the first delivery error is raised. A sibling `.dispatch.sqlite` file serializes dispatchers sharing the same path. Overlapping runs skip the batch. Lost acknowledgements can still cause repeat deliveries, so the receiver must deduplicate durably.

## Escopo

O laboratório simula o receptor com uma função local, e o arquivo de reserva faz com que só um despacho envie por vez. Não há limite de tentativas, backoff nem fila de mensagens mortas: um evento que sempre falha fica pendente para sempre. A reentrega depende de uma nova chamada a `dispatch()`. Se o receptor aplicar o efeito e a confirmação se perder, a outbox pode reenviar o evento. Em produção, o receptor precisa registrar a deduplicação de forma durável e consistente com o efeito aplicado.

O [Webhook Lab](https://github.com/Yann-Xavier/webhook-lab) explora o outro lado desse fluxo: como o receptor lida com a chegada repetida de um evento.

## Dados e privacidade

- Use apenas dados sintéticos. O laboratório grava somente IDs de eventos, sem conteúdo.
- Os testes criam o banco em uma pasta temporária e a removem ao final. Bancos criados fora dos testes não são apagados automaticamente. Para apagar os dados, remova o banco e o arquivo auxiliar `.dispatch.sqlite` ao lado dele, com nenhum worker em execução.
- Os arquivos `*.sqlite` e `*.sqlite3` estão no `.gitignore`, para que bancos locais não sejam versionados.

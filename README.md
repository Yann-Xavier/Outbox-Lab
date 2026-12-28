# Outbox Lab v1.6

[English](README.en.md)

O receptor abriu um chamado, mas a resposta se perdeu. Repetir o pedido pode abrir outro. Este laboratório usa Python e SQLite para mostrar quando vale tentar de novo e quando o resultado precisa ser investigado.

## Como executar

Use Python 3.11 ou superior e um diretório local com permissão de escrita. Não há pacotes externos. Na raiz do projeto, execute `python -m unittest -v`.

`record()` grava o evento e a intenção de entrega na mesma transação. O ID deve ser uma string com pelo menos um caractere que não seja espaço em branco. Cada chamada a `dispatch()` tenta uma vez cada evento elegível no início do lote. Eventos independentes podem ser entregues fora de ordem. Ao final, o worker relança a primeira exceção de envio. Uma falha do próprio banco interrompe o lote.

## Quando o envio se repete

| Resultado de `send(event_id)` | O que o worker faz |
| --- | --- |
| `True` ou `None` | Confirma a entrega. Uma função sem retorno explícito também confirma. |
| `TransientError` | Agenda nova tentativa se ainda houver saldo. Use apenas quando souber que a operação não teve efeito. |
| `PermanentError` | Registra `permanent` e interrompe os envios desse evento. |
| Outro retorno, inclusive `False` | Registra `invalid_ack`, interrompe os envios e sinaliza `ValueError`. |
| Timeout ou outra exceção comum | Registra `unknown`. Só agenda se `idempotent=True` e ainda houver tentativas. |

Por padrão, `max_attempts=3` inclui o primeiro envio. O intervalo começa com `base_delay=1` segundo e dobra até `max_delay=60` segundos. O atraso sorteado fica entre metade e o total desse intervalo. O prazo é contado a partir da falha. É preciso chamar `dispatch()` novamente. Não há temporizador em segundo plano.

Use `idempotent=True` em cada execução somente se o receptor conseguir impedir efeitos repetidos para o mesmo ID. A opção não implementa essa proteção. O adaptador controla o timeout da chamada e deve lançar uma exceção se não puder confirmar o resultado.

## Demonstração

Salve o trecho como `demo.py` na raiz e execute `python demo.py`. O relógio simulado e o atraso máximo de cada intervalo tornam o resultado reproduzível.

```python
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from lab import TransientError, dispatch, initialize, record

def send(event):
    if event == "A":
        raise TransientError("busy")
    return True

with TemporaryDirectory() as folder:
    path = Path(folder) / "demo.sqlite"
    initialize(path)
    record(path, "A")
    record(path, "B")
    for now in (100, 101, 104, 112):
        try:
            dispatch(path, send, base_delay=4, clock=lambda: now, jitter=lambda: 1)
        except TransientError:
            pass
        with closing(sqlite3.connect(path)) as db:
            print(now, db.execute(
                "SELECT id, delivered, attempts, last_error, next_attempt_at "
                "FROM outbox ORDER BY id"
            ).fetchall())
```

B é entregue uma vez no instante 100. A falha em 100, 104 e 112. Em 101 ainda é cedo para repetir. Depois da terceira tentativa, A permanece com `delivered=0` e `next_attempt_at=NULL`, sem novo envio agendado.

## Revisão após perda de confirmação

Salve o exemplo como `review.py` e execute `python review.py`. O receptor grava o chamado antes do timeout. A segunda execução simula a volta do serviço.

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from lab import confirm, dispatch, initialize, pending_review, receive, record

with TemporaryDirectory() as folder:
    src = Path(folder) / "sender.sqlite"
    dst = Path(folder) / "receiver.sqlite"
    initialize(src)
    record(src, "A")

    def lost_ack(key):
        receive(dst, key)
        raise TimeoutError()

    try:
        dispatch(src, lost_ack)
    except TimeoutError:
        pass
    calls = []
    dispatch(src, calls.append, idempotent=True)
    print(calls, pending_review(src))
    print(confirm(src, "A", dst), pending_review(src))
```

A primeira linha mostra `[] ['A']`. O worker não chamou o receptor e A continua em revisão. A segunda mostra `True []`. O operador confirmou a entrega consultando o chamado no destino.

`pending_review()` lista entregas sem confirmação e sem nova tentativa agendada, inclusive após uma interrupção. Se o lote ou outra revisão estiver em andamento, a consulta e a confirmação lançam `WorkerBusy`. Tente novamente após o término. O bloqueio abrange o lote inteiro.

`confirm()` abre o destino em modo de leitura. Retorna `False` se faltar o chamado ou se a entrega não estiver em revisão. Se o banco estiver inacessível ou sem a tabela, a consulta gera um erro do SQLite. Nenhum desses caminhos autoriza reenvio.

Use um banco de destino confiável por integração e IDs únicos que nunca sejam reutilizados. O operador escolhe o arquivo. O laboratório não autentica o operador nem verifica se ele escolheu o destino certo. Em `receive()`, a própria linha em `tickets` representa o chamado. A chave primária evita duplicatas mesmo após reabrir o arquivo. Essa proteção não abrange efeitos em APIs externas.

Consulte `SELECT event_id, attempt, action, created_at FROM history ORDER BY rowid`. Cada alteração e seu registro compartilham uma transação. Se o processo cair durante o envio, o último registro pode ser `sending`. Guarde apenas IDs fictícios e proteja os arquivos locais.

## A confirmação entrou na fila?

Se `confirm()` lançar `WorkerBusy`, a tentativa de revisão foi recusada. Nada ficou na fila. O lote ou outra revisão pode estar usando a trava. Consulte o banco do emissor antes de tentar outra vez.

```sh
python lab.py sender.sqlite
```

Substitua `sender.sqlite` pelo caminho do banco que você já inicializou. Em Python, use `review_status(src)`. O comando imprime o mesmo resultado em JSON.

| Campo | Como interpretar |
| --- | --- |
| `busy` | Indica se a trava estava ocupada no momento da consulta. Não identifica quem a detinha. |
| `pending_review` | Com a trava ocupada, vale `null`. Com a trava livre, mostra os IDs em revisão. Uma lista vazia indica que não havia pendências para revisar. |
| `last_progress` | Último resultado de envio gravado no emissor, com ID, tentativa, ação e horário UTC. Vale `null` se ainda não houver resultado. |

No [teste com dois processos](test_supervisor.py), A termina e B fica preso durante o envio. A consulta mostra `busy=true`, `pending_review=null` e A como último progresso. Depois que o processo termina à força, B aparece em revisão. Na retomada, o worker envia apenas C.

Se a trava estiver livre e o ID continuar na lista, tente `confirm(src, event_id, dst)` com o receptor correto. A trava pode voltar a ficar ocupada entre as chamadas. Nesse caso, consulte de novo. A consulta não autoriza reenvio.

O último resultado pode pertencer a um lote anterior. Entregas e falhas gravadas contam como progresso. Iniciar um envio, registrar um evento ou confirmar manualmente não altera esse indicador.

A consulta abre o emissor somente para leitura e tenta reservar a trava auxiliar apenas ao abrir o snapshot. O arquivo auxiliar exige permissão de escrita. Isso pode criar o arquivo de trava e fazer um despacho simultâneo pular a execução. Consulte sob demanda. Se um despacho pular a execução, o próximo poderá processar os eventos elegíveis. A v1.6 mantém o esquema da v1.5.

## O que acontece se o worker parar no meio do lote?

`dispatch()` não tem prazo próprio. Se o envio ficar preso, o processo mantém a trava. Para limitar a espera, rode o lote com `supervise()`. O supervisor inicia um processo separado. Se o prazo vencer, ele encerra o filho, aguarda sua saída e sinaliza `TimeoutError`.

Execute `python -m unittest -v test_supervisor` na raiz. Os testes simulam a queda e a espera sem resposta depois que o destino grava B, antes da confirmação.

| Evento | Após a interrupção | Na próxima execução |
| --- | --- | --- |
| A | Entrega confirmada | O worker pula A. |
| B | Resultado `unknown`, sem reenvio agendado | B fica em revisão. O operador confirma a entrega consultando o destino. |
| C | Nenhuma tentativa | O worker envia C. |

O teste de espera usa cinco segundos para o lote. Enquanto o worker está ativo, a revisão retorna `WorkerBusy`. Após o encerramento, a revisão volta a funcionar sem apagar o arquivo de trava. Se a interrupção ocorrer antes de o destino registrar B, a falta de evidência mantém a pendência aberta.

Para executar um lote supervisionado, salve o exemplo em `batch.py` e rode `python batch.py`. O exemplo imprime `[]` porque o receptor confirma as entregas.

```python
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from lab import initialize, pending_review, receive, record, supervise

if __name__ == "__main__":
    with TemporaryDirectory() as folder:
        src = Path(folder) / "sender.sqlite"
        dst = Path(folder) / "receiver.sqlite"
        initialize(src)
        for key in "ABC":
            record(src, key)
        supervise(src, partial(receive, dst), timeout=15)
        print(pending_review(src))
```

O prazo em segundos começa após `start()` e vale para o lote inteiro, inclusive a inicialização do filho. Use funções importáveis e argumentos serializáveis com `spawn`. Alterações na memória do filho ficam no filho. Se outro lote já detém a trava, o despacho retorna sem enviar.

Uma falha de envio relatada pelo filho ou uma saída prematura gera `RuntimeError` no supervisor. Consulte o banco para identificar o que ficou pendente. O prazo não cancela uma operação remota. Configure também o timeout do adaptador. A supervisão cobre apenas o filho direto e depende de o supervisor permanecer ativo e de o sistema operacional encerrar o filho.

## Lote lento ou envio travado?

Nos [testes de supervisão](test_supervisor.py), oito envios de meio segundo levam pelo menos quatro segundos. Com `idle_timeout=3`, o lote termina. Com o mesmo limite de inatividade, se o segundo envio travar após gravar o chamado, o supervisor interrompe o worker mesmo com outra thread emitindo sinais de vida. B fica em revisão. Na retomada, só C é enviado.

Para experimentar os dois limites juntos, substitua a chamada no exemplo acima por `supervise(src, partial(receive, dst), timeout=15, idle_timeout=3)`.

- `timeout` limita o lote inteiro. `idle_timeout` mede o tempo desde a partida ou o último resultado gravado. O primeiro prazo a vencer encerra o processo.
- O relógio é monotônico. Gravar uma entrega ou uma falha renova o prazo de inatividade. Iniciar um envio não o renova. Se houver falhas tratadas, o filho ainda informa o erro ao fim do lote.
- Um único envio lento pode ultrapassar o limite mesmo funcionando. Inclua margem para a inicialização do filho e para a tentativa mais demorada.

Informe pelo menos um prazo positivo de até 2.147.483 segundos. As versões 1.3 e 1.4 usam o mesmo esquema de banco da 1.5.

## Atualização e limites

Pare os workers antigos, faça uma cópia do banco e confira as pendências da v1.1 antes de retomar os envios. Execute `initialize(path)` antes do primeiro despacho. A migração mantém os registros e começa a contagem em zero porque a versão anterior não guardava tentativas. Pendências antigas ficam elegíveis imediatamente, mesmo quando a confirmação anterior pode ter se perdido. IDs inválidos antigos são preservados e recusados.

O worker grava a tentativa antes de enviar. Se o processo parar nesse intervalo, o evento fica com resultado desconhecido e sem agendamento. `last_error` guarda a categoria, sem a mensagem original. `next_attempt_at` usa segundos Unix. Para localizar pendências sem agendamento após o lote, consulte `SELECT id, attempts, last_error FROM outbox WHERE delivered = 0 AND next_attempt_at IS NULL`.

Na v1.2, pare os workers, faça backup e rode `initialize(path)`. A atualização preserva as tentativas e os prazos. O histórico começa na v1.3. Mantenha o arquivo auxiliar `.dispatch.sqlite` enquanto o laboratório estiver em uso. Um despacho sobreposto retorna sem enviar.

[test_review.py](test_review.py) cobre revisão, concorrência, migração e reentrega. Os testes em [test_lab.py](test_lab.py) e [test_retries.py](test_retries.py) cobrem transação, reentrega, concorrência entre processos, migração, interrupção, queda real do processo e prazos. O [Webhook Lab](https://github.com/Yann-Xavier/webhook-lab) explora a recepção de eventos duplicados.

## Dados e privacidade

Use apenas dados sintéticos. O banco do emissor guarda o ID de cada evento, o número de tentativas, a categoria do último erro, o próximo prazo e, em `history`, cada ação com data e hora, sem payload e sem a mensagem das exceções. O banco do receptor usado por `receive()` guarda só os IDs em `tickets`. O histórico não tem retenção automática e cresce a cada tentativa. Os testes criam os bancos em pastas temporárias e as removem ao final. Para apagar os dados criados fora dos testes, pare os workers e remova o banco do emissor, o arquivo `.dispatch.sqlite` ao lado dele e o banco do receptor. Os arquivos `*.sqlite` e `*.sqlite3` estão no `.gitignore`.

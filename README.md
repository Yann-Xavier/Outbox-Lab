# Outbox Lab v1.2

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

## Atualização e limites

Pare os workers antigos, faça uma cópia do banco e confira as pendências da v1.1 antes de retomar os envios. Execute `initialize(path)` antes do primeiro despacho. A migração mantém os registros e começa a contagem em zero porque a versão anterior não guardava tentativas. Pendências antigas ficam elegíveis imediatamente, mesmo quando a confirmação anterior pode ter se perdido. IDs inválidos antigos são preservados e recusados.

O worker grava a tentativa antes de enviar. Se o processo parar nesse intervalo, o evento fica com resultado desconhecido e sem agendamento. `last_error` guarda a categoria, sem a mensagem original. `next_attempt_at` usa segundos Unix. Para localizar pendências sem agendamento após o lote, consulte `SELECT id, attempts, last_error FROM outbox WHERE delivered = 0 AND next_attempt_at IS NULL`.

O arquivo auxiliar `.dispatch.sqlite` impede dois despachos simultâneos no mesmo caminho local. Não o remova durante o uso. Uma execução sobreposta retorna sem enviar. O receptor é simulado. O laboratório não implementa reconciliação externa, revisão humana nem deduplicação durável no destino.

Os testes em [test_lab.py](test_lab.py) e [test_retries.py](test_retries.py) cobrem transação, reentrega, concorrência entre processos, migração, interrupção, queda real do processo e prazos. O [Webhook Lab](https://github.com/Yann-Xavier/webhook-lab) explora a recepção de eventos duplicados.

## Dados e privacidade

Use apenas dados sintéticos. O banco guarda o ID de cada evento, o número de tentativas, a categoria do último erro e o próximo prazo, sem payload e sem a mensagem das exceções. Os testes criam os bancos em pastas temporárias e as removem ao final. Bancos criados fora dos testes não são apagados automaticamente: para apagar os dados, pare os workers e remova o banco e o arquivo `.dispatch.sqlite` ao lado dele. Os arquivos `*.sqlite` e `*.sqlite3` estão no `.gitignore`.

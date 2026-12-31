# Runner Python SDK

SDK Python oficial para reportar transações de execução de automações do Runner.

Automações executadas pelo Runner recebem a configuração de progresso por meio
de variáveis de ambiente. Este pacote lê essas variáveis, envia atualizações de
transação tipadas para o endpoint local do Runner e se torna um no-op seguro
quando o script roda fora do Runner.

## Instalação

Depois que a primeira versão pública for publicada:

```bash
pip install runner-python-sdk
```

Com `uv`:

```bash
uv add runner-python-sdk
```

Até que exista uma versão no PyPI, o pacote também pode ser instalado a partir
do repositório público:

```bash
pip install "runner-python-sdk @ git+https://github.com/dclick-rj/runner-python-sdk.git"
uv add "runner-python-sdk @ git+https://github.com/dclick-rj/runner-python-sdk.git"
```

## Uso

```py
import runner

transaction = runner.create_transaction(
    key="invoice_collection",
    label="Coleta de notas fiscais",
    request_id="request-123",
    status=runner.TransactionStatus.RUNNING,
    total_items=100,
    metadata={"source": "sefaz"},
)

transaction.addItem(
    status=runner.TransactionItemStatus.SUCCESS,
    value={"invoiceNumber": "NF-001"},
)

transaction.addItems(
    [
        {
            "status": runner.TransactionItemStatus.SUCCESS,
            "value": {"invoiceNumber": "NF-002"},
            "service_item_code": "NFE",
        },
        {
            "status": runner.TransactionItemStatus.ERROR,
            "message": "XML ausente",
            "value": {"invoiceNumber": "NF-003", "reason": "missing_xml"},
        },
    ]
)

transaction.finish(
    status=runner.FinalTransactionStatus.PARTIALLY_COMPLETED,
    message="90 notas coletadas, 10 com falha",
)
```

Para o caso comum de uma transação principal por execução de automação:

```py
import runner

with runner.main_transaction(
    key="invoice_collection",
    label="Coleta de notas fiscais",
    total_items=100,
) as transaction:
    transaction.report(message="Coletando notas fiscais")
    transaction.addItem(
        status=runner.TransactionItemStatus.SUCCESS,
        value={"invoiceNumber": "NF-001"},
    )
```

O gerenciador de contexto reporta `running` ao entrar, `success` em uma saída
normal e `failed` se o bloco levantar uma exceção.

Os valores de status são expostos como enums:

- `runner.TransactionStatus`
- `runner.FinalTransactionStatus`
- `runner.TransactionItemStatus`
- `runner.ExecutionCompletionStatus`


### Status final da execucao

A automacao tambem pode solicitar qual status o Runner deve aplicar quando a
execucao terminar:

```py
import runner

runner.set_completion_status(runner.ExecutionCompletionStatus.ERROR)
```

Tambem e possivel chamar `runner.request_completion_status("success")`,
`"error"` ou `"stopped"`. Essa chamada usa o mesmo `RUNNER_PROGRESS_TOKEN` e
nao consome a sequencia de progresso das transacoes.

Itens de transação aceitam apenas `TransactionItemStatus.SUCCESS` ou
`TransactionItemStatus.ERROR` na API pública do SDK.

Um item pode informar o item de serviço que atendeu com `service_item_code`,
tanto em `addItem(..., service_item_code="NFE")` quanto nos dicionários de
`addItems`. O campo é opcional; com ele, o relatório de uso de serviço atribui o
item de transação a esse item de serviço em vez de usar a chave da transação.

## Execuções concorrentes

Abra um contexto por execução dentro de cada tarefa. As funções de
`runner` usam o cliente ativo sem alterar `os.environ`.

```python
import asyncio
import runner


async def processar(execution_id, token):
    config = runner.RunnerProgressConfig(
        progress_url="https://progress.example.org",
        execution_id=execution_id,
        token=token,
    )
    with runner.execution_context(config):
        tx = await asyncio.to_thread(runner.create_transaction, key="lote")
        await asyncio.to_thread(tx.finish, status="success")


async def executar(token_a, token_b):
    await asyncio.gather(processar("a", token_a), processar("b", token_b))
```

Cada entrada com uma configuração cria um cliente. Para personalizar o
transporte ou ativar `raise_on_error`, passe um `RunnerProgressClient` a
`runner.execution_context(client)`. Uma transação mantém o cliente que a criou.
Ao sair do bloco, inclusive por exceção, o SDK restaura o cliente anterior.
Fora dos contextos, as funções usam o cliente padrão, configurado na primeira
chamada pelas variáveis de ambiente abaixo.

No mesmo processo, todos os clientes que usam a mesma URL de progresso
(ignorando barras finais) e o mesmo ID de execução compartilham a sequência
de transações e itens, inclusive o cliente padrão. A sequência começa em zero
e continua ao reabrir o contexto ou trocar o token. Cada tentativa consome um
número. O próximo envio dessa execução aguarda o retorno do anterior.
Outras execuções podem enviar em paralelo. Um transporte personalizado não
deve chamar novamente o envio para a mesma execução enquanto atende uma chamada.

### Tarefas e threads

Em funções `async def`, use `with runner.execution_context(config)` dentro
da função, como no exemplo acima. Como decorador de uma função assíncrona,
o contexto termina na criação da corrotina, antes de seu corpo executar.
Tarefas criadas com `asyncio.create_task` herdam o contexto da criação.
Aguarde as subtarefas antes de encerrar a execução.

`asyncio.to_thread` propaga o contexto e evita bloquear o loop durante o
HTTP síncrono. Com `ThreadPoolExecutor.submit` ou `loop.run_in_executor`,
copie o contexto a cada envio. Sem a cópia, um worker sem contexto próprio
usa o cliente padrão, mesmo quando a tarefa que o chamou tem um cliente ativo.

```python
from contextvars import copy_context

# Com um ThreadPoolExecutor já criado, em código síncrono
with runner.execution_context(config):
    future = pool.submit(copy_context().run, runner.report_transaction, key="lote")
    result = future.result()


async def enviar(pool, config):
    loop = asyncio.get_running_loop()
    with runner.execution_context(config):
        return await loop.run_in_executor(
            pool, copy_context().run, lambda: runner.report_transaction(key="lote")
        )
```

### Limites

O SDK mantém um resumo da URL de transações, um contador e uma trava por
execução usada até o processo terminar. Esse registro não guarda tokens nem
clientes e cresce com o número de execuções distintas. Use a mesma URL e um
único processo para publicar cada execução. Aliases de URL, processos separados
e reinícios não compartilham a sequência. Após um timeout, o SDK não controla
quando o servidor concluirá a requisição anterior.

## Ambiente do Runner

O Runner injeta estas variáveis nos processos de automação:

- `RUNNER_PROGRESS_URL`
- `RUNNER_PROGRESS_EXECUTION_ID` ou `RUNNER_EXECUTION_ID`
- `RUNNER_PROGRESS_TOKEN`

O SDK envia atualizações de transação para:

```text
POST {RUNNER_PROGRESS_URL}/internal/executions/{RUNNER_EXECUTION_ID}/transactions
```

Itens de transação são enviados para:

```text
POST {RUNNER_PROGRESS_URL}/internal/executions/{RUNNER_EXECUTION_ID}/transactions/{transaction_id}/items
```

Solicitacoes de status final da execucao sao enviadas para:

```text
POST {RUNNER_PROGRESS_URL}/internal/executions/{RUNNER_EXECUTION_ID}/completion-status
```

O token é enviado como `Authorization: Bearer ...`.

Quando alguma variável obrigatória está ausente ou em branco, as chamadas
retornam um resultado no-op e não fazem requisições HTTP.

## Desenvolvimento

```bash
python -m venv .venv
.venv\Scripts\python -m pip install -e ".[dev]"
.venv\Scripts\python -m pytest
```

Gerar uma distribuição:

```bash
python -m build
```

A publicação está configurada em `.github/workflows/publish.yml` para PyPI
Trusted Publishing quando uma release do GitHub for publicada.


## Execução gerenciada

Use Python 3.9 a 3.12. O modo local continua sendo o padrão e mantém o
comportamento sem envio quando falta configuração. Para exigir entrega,
crie o cliente com `managed=True`. Configure `RUNNER_PROGRESS_URL` com a URL
base HTTPS (HTTP somente em loopback), `RUNNER_PROGRESS_EXECUTION_ID` e
`RUNNER_PROGRESS_TOKEN` no ambiente de execução. O identificador legado
`RUNNER_EXECUTION_ID` também é aceito. Não registre as credenciais.

```python
import runner

client = runner.RunnerProgressClient(managed=True)
with runner.execution_context(client):
    pedido = runner.get_current_request()
    codigo = "RELATORIO"
    unidade = "resumo-2026-01"
    with runner.main_transaction(key="resumos", request_id=pedido["id"]) as tx:
        if not runner.is_delivered(service_item_code=codigo, unit_key=unidade):
            tx.add_item(
                status="success",
                service_item_code=codigo,
                unit_key=unidade,
                value={"arquivo": "resumo-01.pdf"},
            )
    runner.complete(status="success", output_data={"periodo": "2026-01"})
```

- `get_current_request()` retorna o pedido autorizado com `id`, `identification`,
  `data` (objeto ou `None`) e `services`. Cada serviço traz seus `items`.
- `is_delivered()` retorna um booleano. Mantenha a mesma chave para a mesma
  unidade do pedido e serviço, inclusive ao retomar em outra execução.
  Use outra chave para uma nova emissão intencional. Uma consulta negativa
  não reserva a unidade. Proteja também os efeitos externos contra repetição.
- Em modo gerenciado cada item exige código e chave. Listas e itens embutidos
  aceitam `service_item_code` e `unit_key` ou `serviceItemCode` e `unitKey`.
  O servidor pode recusar conteúdo divergente para a mesma chave.
- `complete(status="error", output_data={})` comunica falha técnica.
  Os estados de conclusão são `success` e `error`. A conclusão retorna
  `{"ok": True}`. A entrega é registrada por item. O aviso legado
  `set_completion_status()` continua independente.
- Chame `renew()` antes da expiração para obter a nova validade em `expiresAt`.
  A renovação é explícita.
- Configuração ausente, falha de transporte e rejeição geram
  `RunnerProgressError`. Entradas inválidas podem gerar `ValueError`.
  Se o bloco falhar, a exceção de negócio é preservada mesmo se o reporte falhar.
- Leituras, envios sequenciados e conclusão com o mesmo corpo têm até três
  tentativas, com esperas de 0,25 e 0,5 s, em timeout, interrupção da conexão
  ou HTTP 408, 429, 500, 502, 503 e 504. A sequência, o horário e o conteúdo
  permanecem iguais. Renovação, aviso legado e chamadas locais têm uma tentativa.
  Corrija a entrada (400), credencial (401), permissão (403) ou conflito (409)
  antes de prosseguir.
- Para trabalhos concorrentes, crie um cliente por tarefa com
  `RunnerProgressConfig(progress_url=base, execution_id=execucao, token=credencial)`
  e passe essa configuração a `RunnerProgressClient(config, managed=True)`.
  Entre em `execution_context` dentro da thread. Evite alterar o ambiente global.
  A sequência é compartilhada por execução e URL no mesmo processo.

### Compatibilidade e concorrência

O modo gerenciado exige um servidor que reconheça as chaves por unidade,
ofereça consulta, renovação e conclusão e responda com sucesso HTTP 2xx
ao receber novamente um envio idêntico já gravado. A permissão de HTTP em
loopback facilita testes. Para o endpoint local do Electron, mantenha o
modo local. Ele pode recusar uma sequência repetida com 409. A SDK propaga
esse conflito porque a resposta não confirma qual conteúdo foi gravado.

Nas operações seguras, a SDK também repete falhas temporárias de DNS,
rede ou destino inalcançável e interrupções da negociação TLS. Falhas de
validação de certificado e nomes inexistentes encerram a tentativa.

Uma thread do pool não herda automaticamente o contexto. Sem vínculo
explícito, as funções de módulo usam o cliente padrão, que pode retornar
`noop=True` e `ok=True` sem enviar dados. A chamada `execution_context(config)`
cria um cliente local. Passe o cliente gerenciado dentro de cada tarefa ou
use uma cópia independente de `copy_context()` por submissão.

Antes de chamar `complete()`, aguarde todos os trabalhos com `future.result()`
ou `join()` e trate os erros. A conclusão aguarda o envio sequenciado em
andamento e suas retentativas na mesma execução, mas não conhece tarefas
que ainda não começaram a enviar.

## Notas da candidata e reversão

A candidata mantém os metadados 0.2.0. Acrescenta o modo gerenciado opcional
e corrige `RequestEventStatus.SUCESSO` para `"sucesso"`. Para informar erro,
use `RequestEventStatus.ERRO` ou `"erro"`. Scripts locais podem continuar
usando as chamadas anteriores.

Guarde o wheel anterior e seu SHA-256 antes da atualização. Como os dois
artefatos podem ter a mesma versão, fixe o commit completo e o hash do wheel
no registro da instalação. Confira o hash com `python -m pip hash` e instale
o arquivo validado em ambiente virtual limpo.

```bash
python -m pip install --force-reinstall ./dist/runner_python_sdk-0.2.0-py3-none-any.whl
python -m pip check
```

Para reverter, restaure o script anterior junto com seu ambiente ou reinstale
o wheel guardado com `python -m pip install --force-reinstall ./anterior/runner_python_sdk-0.2.0-py3-none-any.whl`.
Execute um teste local antes de retomar os trabalhos. A pinagem
`runner-python-sdk==0.2.0` sozinha não distingue esses builds.


### Managed batches

Use one managed client per execution. Call `client.pending_items()` once and
distribute the returned rows to workers. For each row use
`transaction.success(row, {})` or `transaction.fail(row, "TIMEOUT")`.
If the deployment enables document storage, call `client.upload_pdf(row, pdf_bytes)`
before reporting success. Join all workers before finishing the transaction and
calling complete. A new execution receives only pending rows. Never generate a
new key for a retry or log row contents.

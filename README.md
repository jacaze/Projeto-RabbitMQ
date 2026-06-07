# RabbitMQ — Ingestão Massiva de Logs com Node.js

> Arquitetura de alta carga para processar **4 milhões de eventos de logs** usando RabbitMQ instalado localmente (sem Docker) e Node.js com `amqplib`.

---

## Visão Geral da Arquitetura

```
[Producer Node.js]
      │  Publisher Confirms (ConfirmChannel)
      │  persistent: true
      ▼
[Exchange: Default]
      │  Routing Key → logs_ingestion_queue
      ▼
┌──────────────────────────────────────┐
│  logs_ingestion_queue                │
│  durable: true                       │
│  x-queue-mode: lazy   ← RAM estável │
│  x-queue-version: 2   ← CQv2        │
│  x-dead-letter-exchange: logs_dlx    │
│  x-max-delivery-count: 3            │
└──────────────────────────────────────┘
      │  prefetch(1) por worker
      ▼
[Worker 1] [Worker 2] [Worker 3] [Worker N]
  channel.ack()          channel.nack()
                               │
                               ▼
                     ┌─────────────────┐
                     │   logs_dlq      │
                     │ (quarentena)    │
                     └─────────────────┘
```

### Decisões Técnicas

| Mecanismo | Por quê |
|---|---|
| **Lazy Queue** | Mensagens vão direto para disco. Sem pressão de RAM mesmo com 4M de backlog. |
| **CQv2 (`x-queue-version: 2`)** | Storage dedicado por fila. Sem contenção de arquivo global. |
| **ConfirmChannel** | Producer aguarda confirmação do broker. Zero perda silenciosa de dados. |
| **`persistent: true`** | Payload gravado em disco (WAL). Sobrevive a crashes do broker. |
| **`prefetch(1)`** | Distribuição justa entre workers. Elimina o Round-Robin desequilibrado. |
| **DLQ + `x-max-delivery-count`** | Logs malformados não bloqueiam a fila. Isolados para análise. |
| **`noAck: false`** | Confirmação manual. Se o worker cair, o broker reenfileira automaticamente. |

---

## Pré-requisitos

- **Node.js** ≥ 18
- **RabbitMQ** ≥ 3.10 (recomendado 3.12+)

---

## 1. Instalação do RabbitMQ (sem Docker)

### Ubuntu / Debian

```bash
sudo apt-get update
sudo apt-get install -y erlang rabbitmq-server
sudo rabbitmq-plugins enable rabbitmq_management
sudo systemctl enable --now rabbitmq-server

# Criar usuário admin
sudo rabbitmqctl add_user admin 'p@ssword'
sudo rabbitmqctl set_user_tags admin administrator
sudo rabbitmqctl set_permissions -p / admin '.*' '.*' '.*'
```

### macOS (Homebrew)

```bash
brew install rabbitmq
/opt/homebrew/sbin/rabbitmq-plugins enable rabbitmq_management
brew services start rabbitmq

# Criar usuário admin
rabbitmqctl add_user admin 'p@ssword'
rabbitmqctl set_user_tags admin administrator
rabbitmqctl set_permissions -p / admin '.*' '.*' '.*'
```

### Windows

1. Instale o **Erlang OTP**: https://erlang.org/download/otp_win64_26.2.exe  
2. Instale o **RabbitMQ**: https://github.com/rabbitmq/rabbitmq-server/releases/latest  
3. No Prompt de Comando (como Administrador):

```cmd
rabbitmq-plugins enable rabbitmq_management
rabbitmqctl add_user admin p@ssword
rabbitmqctl set_user_tags admin administrator
rabbitmqctl set_permissions -p / admin .* .* .*
```

> Você também pode usar o script automatizado:
> ```bash
> bash scripts/install-rabbitmq.sh
> ```

---

## 2. Configuração do RabbitMQ

Copie o arquivo `config/rabbitmq.conf` para o diretório correto do RabbitMQ:

| Sistema | Caminho |
|---|---|
| Linux | `/etc/rabbitmq/rabbitmq.conf` |
| macOS (Homebrew Intel) | `/usr/local/etc/rabbitmq/rabbitmq.conf` |
| macOS (Homebrew Apple Silicon) | `/opt/homebrew/etc/rabbitmq/rabbitmq.conf` |
| Windows | `C:\Users\<user>\AppData\Roaming\RabbitMQ\rabbitmq.conf` |

Reinicie o RabbitMQ após copiar:

```bash
# Linux
sudo systemctl restart rabbitmq-server

# macOS
brew services restart rabbitmq
```

Parâmetros principais configurados:

```ini
vm_memory_high_watermark.absolute = 512MiB   # Bloqueia produtores em 512 MB de RAM
disk_free_limit.absolute = 1GB               # Para o broker se disco < 1 GB livre
heartbeat = 30                               # Detecta conexões mortas em 30s
```

---

## 3. Instalação das Dependências Node.js

```bash
npm install
npm install csv-parser
```

---

## 4. Variáveis de Ambiente

Edite o arquivo `.env` conforme necessário:

```env
RABBITMQ_HOST=localhost
RABBITMQ_PORT=5672
RABBITMQ_USER=admin
RABBITMQ_PASS=p@ssword

QUEUE_NAME=logs_ingestion_queue
DLQ_NAME=logs_dlq
DLQ_EXCHANGE=logs_dlx

TOTAL_LOGS=4000000       # Quantidade de logs a publicar
WORKER_COUNT=4           # Número de workers paralelos
PREFETCH_COUNT=1         # Msgs por worker sem ack pendente
LOG_INTERVAL=100000      # Log de progresso a cada N msgs
```

---

## 5. Execução

### Passo 1 — Configurar filas (execute uma vez)

```bash
npm run setup
```

Isso cria:
- `logs_ingestion_queue` (Lazy, Durable, CQv2, com DLX)
- `logs_dlq` (Dead Letter Queue para logs com falha)

### Passo 2 — Iniciar workers (em um terminal separado)

```bash
# Inicia N workers em paralelo (N definido em WORKER_COUNT no .env)
npm run worker:multiple

# Ou inicia um único worker
npm run worker
```

### Passo 3 — Iniciar o producer

```bash
npm run producer
```

### Passo 4 — Monitorar (opcional, em outro terminal)

```bash
npm run monitor
```

Ou acesse o painel web: **http://localhost:15672** (admin / p@ssword)

---

## 6. Estrutura do Projeto

```
rabbitmq-logs-project/
├── .env                        # Variáveis de ambiente
├── package.json
├── config/
│   ├── connection.js           # Helper de conexão com retry
│   ├── setup-queue.js          # Declaração das filas (execute antes)
│   └── rabbitmq.conf           # Config do broker (copie para /etc/rabbitmq/)
├── producer/
│   └── producer.js             # Publicação assíncrona de 4M logs
├── consumer/
│   ├── worker.js               # Worker individual (ack/nack/DLQ)
│   └── worker-manager.js       # Orquestrador de múltiplos workers (cluster)
└── scripts/
    ├── monitor.js              # Monitor de filas via Management API
    ├── install-rabbitmq.sh     # Instalação automatizada (Linux/macOS)
    ├── start-rabbitmq.sh       # Inicia o servidor RabbitMQ
    └── stop-rabbitmq.sh        # Para o servidor RabbitMQ
```

---

## 7. Comportamento Esperado

### Producer

```
[Producer] Iniciando ingestão de 4.000.000 logs na fila 'logs_ingestion_queue'...
[Producer] 100.000 publicados | 99.847 confirmados | 0 falhas | ~42.000 msg/s | 2.4s
[Producer] 200.000 publicados | 199.650 confirmados | 0 falhas | ~41.800 msg/s | 4.8s
...
══════════════════════════════════════════════════
  INGESTÃO CONCLUÍDA
══════════════════════════════════════════════════
  Total publicado : 4.000.000
  Confirmados     : 4.000.000
  Falhas (nack)   : 0
  Tempo total     : 95.40s
  Taxa média      : ~41.929 msg/s
══════════════════════════════════════════════════
```

### Worker

```
[worker-1] Aguardando mensagens na fila 'logs_ingestion_queue'...
[worker-1] 10.000 processados | 0 erros | ~3.200 msg/s | 3.1s
[worker-1] 20.000 processados | 0 erros | ~3.190 msg/s | 6.3s
```

---

## 8. Cenários de Falha e Recuperação

### Worker cai durante processamento

O RabbitMQ detecta o fechamento do TCP. Todas as mensagens sem `ack` são recolocadas automaticamente na fila. O `worker-manager.js` reinicia o processo em 1 segundo.

### Log malformado

O worker lança exceção no processamento → `nack(msg, false, false)`. Após 3 tentativas (`x-max-delivery-count: 3`), a mensagem é movida para a `logs_dlq` para análise. Os demais 3.999.999 logs continuam sendo processados normalmente.

### Pressão de memória no broker

O RabbitMQ dispara o alarme de memória (`vm_memory_high_watermark`) e bloqueia temporariamente os produtores. Com Lazy Queues, este evento raramente ocorre pois as mensagens já estão no disco.

---

## 9. Garantias de Entrega

| Garantia | Mecanismo |
|---|---|
| **At-Least-Once** (padrão) | `Publisher Confirms` + `noAck: false` |
| **Sem duplicação lógica** | Lógica idempotente no worker usando `log.id` único |
| **Durabilidade** | `durable: true` + `persistent: true` + Lazy Queue |
| **Recuperação automática** | Detecção TCP + reenfileiramento automático |

> ⚠️ O RabbitMQ garante **At-Least-Once** nativamente. Para **Exactly-Once**, implemente idempotência no processamento usando o campo `id` do log para evitar inserções duplicadas no banco de dados.

---

## Referências

- [RabbitMQ — Memory and Disk Alarms](https://www.rabbitmq.com/docs/alarms)
- [RabbitMQ — Consumer Prefetch](https://www.rabbitmq.com/docs/consumer-prefetch)
- [RabbitMQ — Publisher Confirms](https://www.rabbitmq.com/docs/confirms)
- [Classic Queues v2 — CloudAMQP](https://www.cloudamqp.com/blog/what-you-need-to-know-about-classic-queues-in-rabbitmq.html)
- [amqplib — npm](https://www.npmjs.com/package/amqplib)

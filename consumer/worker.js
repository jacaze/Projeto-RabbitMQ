'use strict';

/**
 * worker.js
 * ---------------------------------------------------------------
 * Worker individual que consome logs da fila principal.
 *
 * Comportamento:
 *   - prefetch(1): recebe 1 mensagem por vez → distribuição justa
 *   - noAck: false  → confirmação manual obrigatória
 *   - Ack  : msg processada com sucesso
 *   - Nack + requeue: false → após x-max-delivery-count, vai para DLQ
 *   - Recuperação automática: se o worker cair, o RabbitMQ reenfileira
 *     todas as mensagens sem ack detectando o fechamento do TCP
 *
 * Execute um worker:
 *   node consumer/worker.js
 *
 * Para múltiplos workers, use o worker-manager.js
 * ---------------------------------------------------------------
 */

require('dotenv').config();
const { createConnection } = require('../config/connection');

const QUEUE_NAME     = process.env.QUEUE_NAME     || 'logs_ingestion_queue';
const DLQ_EXCHANGE   = process.env.DLQ_EXCHANGE    || 'logs_dlx';
const DLQ_NAME       = process.env.DLQ_NAME        || 'logs_dlq';
const PREFETCH_COUNT = parseInt(process.env.PREFETCH_COUNT || '1', 10);
const WORKER_ID      = process.env.WORKER_ID       || `worker-${process.pid}`;

// Contadores de desempenho
let processed  = 0;
let errors     = 0;
let startTime  = Date.now();

/**
 * Simula o processamento do log (ex.: persistir no Elasticsearch,
 * banco de dados, sistema de arquivos, etc.).
 *
 * Substitua este trecho pelo processamento real da sua aplicação.
 * A função lança um erro se o log estiver malformado, ativando o
 * fluxo de nack → DLQ.
 */
async function processLog(log) {
  // Validação básica de integridade
  if (!log.id || !log.service || !log.timestamp) {
    throw new Error(`Log malformado: campos obrigatórios ausentes. id=${log.id}`);
  }

  // ─── Substitua aqui pelo seu processamento real ───
  // Exemplos:
  //   await elasticsearchClient.index({ index: 'logs', document: log });
  //   await db.collection('logs').insertOne(log);
  //   await fs.appendFile('/var/log/ingestion.log', JSON.stringify(log) + '\n');
  // ─────────────────────────────────────────────────

  // Simula I/O assíncrono leve (remova em produção)
  // await new Promise((r) => setTimeout(r, 1));
}

async function startWorker() {
  console.log(`[${WORKER_ID}] Iniciando worker. PID: ${process.pid}`);

  const connection = await createConnection();
  const channel    = await connection.createChannel();

  // Redeclara (idempotente) para garantir que os parâmetros coincidem
  await channel.assertQueue(QUEUE_NAME, {
    durable: true,
    arguments: {
      'x-queue-mode'            : 'lazy',
      'x-queue-version'         : 2,
      'x-dead-letter-exchange'  : DLQ_EXCHANGE,
      'x-dead-letter-routing-key': DLQ_NAME,
      'x-max-delivery-count'    : 3,
    },
  });

  /**
   * prefetch(1) — Coração da distribuição justa (Competing Consumers)
   *
   * Diz ao RabbitMQ: "Não me envie uma nova mensagem até eu confirmar
   * a atual com ack()". Isso evita que um worker lento acumule um
   * backlog enquanto outros ficam ociosos.
   *
   * Para tarefas rápidas, aumente para 10-50 para reduzir round-trips.
   */
  await channel.prefetch(PREFETCH_COUNT);

  console.log(`[${WORKER_ID}] Aguardando mensagens na fila '${QUEUE_NAME}'...`);

  channel.consume(
    QUEUE_NAME,
    async (msg) => {
      if (msg === null) {
        // Consumidor cancelado pelo broker (ex.: fila deletada)
        console.warn(`[${WORKER_ID}] Consumidor cancelado pelo broker.`);
        return;
      }

      let log;
      try {
        log = JSON.parse(msg.content.toString());
      } catch {
        // JSON inválido — manda para DLQ imediatamente sem re-enfileirar
        console.error(`[${WORKER_ID}] JSON inválido recebido. Enviando para DLQ.`);
        channel.nack(msg, false, false);
        errors++;
        return;
      }

      try {
        await processLog(log);

        // ✅ Confirma o processamento: RabbitMQ descarta a mensagem da fila
        channel.ack(msg);
        processed++;

        if (processed % 10000 === 0) {
          const elapsed  = ((Date.now() - startTime) / 1000).toFixed(1);
          const rate     = Math.round(processed / (Date.now() - startTime) * 1000);
          console.log(
            `[${WORKER_ID}] ${processed.toLocaleString()} processados | ` +
            `${errors} erros | ~${rate.toLocaleString()} msg/s | ${elapsed}s`
          );
        }
      } catch (err) {
        errors++;
        const deliveryCount = (msg.properties.headers?.['x-delivery-count'] || 0) + 1;

        console.error(
          `[${WORKER_ID}] Erro ao processar log #${log?.seq ?? '?'} ` +
          `(entrega ${deliveryCount}/3): ${err.message}`
        );

        /**
         * nack com requeue: false
         *
         * O RabbitMQ NÃO recoloca na mesma fila. Como a fila tem
         * x-dead-letter-exchange e x-max-delivery-count configurados,
         * após 3 tentativas a mensagem é movida automaticamente para a DLQ.
         *
         * Use requeue: true apenas se quiser tentar imediatamente de novo
         * (cuidado: pode causar loop infinito sem DLQ configurada).
         */
        channel.nack(msg, false, false);
      }
    },
    {
      noAck: false, // OBRIGATÓRIO: ativa confirmação manual
    }
  );

  // Encerramento gracioso
  process.on('SIGINT',  () => shutdown(connection, channel));
  process.on('SIGTERM', () => shutdown(connection, channel));
}

async function shutdown(connection, channel) {
  console.log(`\n[${WORKER_ID}] Encerrando worker...`);
  const elapsed = ((Date.now() - startTime) / 1000).toFixed(2);
  console.log(`[${WORKER_ID}] Resumo: ${processed.toLocaleString()} processados, ${errors} erros em ${elapsed}s`);
  try {
    await channel.close();
    await connection.close();
  } catch { /* já fechado */ }
  process.exit(0);
}

startWorker().catch((err) => {
  console.error(`[${WORKER_ID}] Erro fatal:`, err.message);
  process.exit(1);
});

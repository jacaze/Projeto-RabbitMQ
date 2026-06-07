'use strict';

/**
 * setup-queue.js
 * ---------------------------------------------------------------
 * Declara antecipadamente a fila principal (Lazy, Durable, CQv2)
 * e a Dead Letter Queue (DLQ) no RabbitMQ.
 *
 * Execute UMA VEZ antes de iniciar o producer e os workers:
 *   node config/setup-queue.js
 * ---------------------------------------------------------------
 */

require('dotenv').config();
const { createConnection } = require('./connection');

const QUEUE_NAME    = process.env.QUEUE_NAME  || 'logs_ingestion_queue';
const DLQ_NAME      = process.env.DLQ_NAME    || 'logs_dlq';
const DLQ_EXCHANGE  = process.env.DLQ_EXCHANGE || 'logs_dlx';

async function setupQueues() {
  const connection = await createConnection();
  const channel    = await connection.createChannel();

  // ── 1. Dead Letter Exchange (DLX) ─────────────────────────────
  await channel.assertExchange(DLQ_EXCHANGE, 'direct', { durable: true });
  console.log(`[Setup] Exchange DLX '${DLQ_EXCHANGE}' declarada.`);

  // ── 2. Dead Letter Queue (DLQ) ────────────────────────────────
  await channel.assertQueue(DLQ_NAME, {
    durable: true,
    arguments: {
      'x-queue-mode'   : 'lazy',  // Persiste no disco imediatamente
      'x-queue-version': 2,       // CQv2: storage dedicado por fila
    },
  });
  await channel.bindQueue(DLQ_NAME, DLQ_EXCHANGE, DLQ_NAME);
  console.log(`[Setup] DLQ '${DLQ_NAME}' declarada e vinculada à exchange '${DLQ_EXCHANGE}'.`);

  // ── 3. Fila Principal (Lazy + Durable + CQv2 + DLX) ──────────
  await channel.assertQueue(QUEUE_NAME, {
    durable: true,                // Sobrevive a reinícios do broker
    arguments: {
      'x-queue-mode'       : 'lazy',        // Mensagens vão direto para disco → RAM estável
      'x-queue-version'    : 2,             // Melhor throughput e cache de disco
      'x-dead-letter-exchange'  : DLQ_EXCHANGE,  // Redireciona NACKs/expirados para DLQ
      'x-dead-letter-routing-key': DLQ_NAME,
      'x-max-delivery-count': 3,            // Tenta entregar no máximo 3x antes de mandar para DLQ
    },
  });
  console.log(`[Setup] Fila principal '${QUEUE_NAME}' declarada com sucesso.`);

  await channel.close();
  await connection.close();

  console.log('\n✅ Setup concluído. Você já pode iniciar o producer e os workers.\n');
}

setupQueues().catch((err) => {
  console.error('[Setup] Erro fatal:', err.message);
  process.exit(1);
});

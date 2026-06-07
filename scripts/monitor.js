'use strict';

/**
 * monitor.js
 * ---------------------------------------------------------------
 * Monitora o estado da fila principal via HTTP Management API
 * do RabbitMQ. Exibe métricas atualizadas a cada 5 segundos.
 *
 * Requisito: o plugin rabbitmq_management deve estar habilitado:
 *   rabbitmq-plugins enable rabbitmq_management
 *
 * Execute:
 *   node scripts/monitor.js
 * ---------------------------------------------------------------
 */

require('dotenv').config();
const http = require('http');

const HOST       = process.env.RABBITMQ_HOST  || 'localhost';
const MGMT_PORT  = process.env.RABBITMQ_MGMT_PORT || '15672';
const USER       = process.env.RABBITMQ_USER  || 'admin';
const PASS       = process.env.RABBITMQ_PASS  || 'p@ssword';
const QUEUE_NAME = process.env.QUEUE_NAME     || 'logs_ingestion_queue';
const DLQ_NAME   = process.env.DLQ_NAME       || 'logs_dlq';
const VHOST      = encodeURIComponent(process.env.RABBITMQ_VHOST || '/');
const INTERVAL   = 5000; // ms

function fetchQueueStats(queueName) {
  return new Promise((resolve, reject) => {
    const auth    = Buffer.from(`${USER}:${PASS}`).toString('base64');
    const path    = `/api/queues/${VHOST}/${encodeURIComponent(queueName)}`;
    const options = {
      hostname: HOST,
      port    : parseInt(MGMT_PORT, 10),
      path,
      method  : 'GET',
      headers : { Authorization: `Basic ${auth}` },
    };

    const req = http.request(options, (res) => {
      let data = '';
      res.on('data', (chunk) => { data += chunk; });
      res.on('end', () => {
        if (res.statusCode === 200) {
          try { resolve(JSON.parse(data)); }
          catch { reject(new Error('Resposta inválida da API de gerenciamento.')); }
        } else if (res.statusCode === 404) {
          resolve(null); // Fila ainda não existe
        } else {
          reject(new Error(`HTTP ${res.statusCode}: ${data}`));
        }
      });
    });

    req.on('error', reject);
    req.end();
  });
}

function formatNum(n) {
  return (n || 0).toLocaleString('pt-BR');
}

function printStats(label, stats) {
  if (!stats) {
    console.log(`  ${label.padEnd(30)} — fila não encontrada`);
    return;
  }

  const ready        = stats.messages_ready        || 0;
  const unacked      = stats.messages_unacknowledged || 0;
  const total        = stats.messages               || 0;
  const publishRate  = stats.message_stats?.publish_details?.rate?.toFixed(1) || '0.0';
  const deliverRate  = stats.message_stats?.deliver_details?.rate?.toFixed(1)  || '0.0';
  const ackRate      = stats.message_stats?.ack_details?.rate?.toFixed(1)      || '0.0';
  const consumers    = stats.consumers              || 0;
  const memBytes     = stats.backing_queue_status?.ram_msg_count || 0;

  console.log(`  ${label}`);
  console.log(`    Prontas    : ${formatNum(ready).padStart(12)}   Unacked   : ${formatNum(unacked).padStart(12)}   Total: ${formatNum(total)}`);
  console.log(`    Publish/s  : ${String(publishRate).padStart(8)}       Deliver/s : ${String(deliverRate).padStart(8)}   Ack/s: ${ackRate}`);
  console.log(`    Consumers  : ${consumers}   Msgs em RAM: ${formatNum(memBytes)}`);
}

async function monitor() {
  console.clear();
  console.log('══════════════════════════════════════════════════════════');
  console.log('  MONITOR — RabbitMQ Log Ingestion');
  console.log(`  ${new Date().toLocaleString('pt-BR')}`);
  console.log('══════════════════════════════════════════════════════════');

  try {
    const [mainStats, dlqStats] = await Promise.all([
      fetchQueueStats(QUEUE_NAME),
      fetchQueueStats(DLQ_NAME),
    ]);

    console.log('\n  FILA PRINCIPAL:');
    printStats(QUEUE_NAME, mainStats);

    console.log('\n  DEAD LETTER QUEUE:');
    printStats(DLQ_NAME, dlqStats);

    console.log('\n  Acesse o painel completo: http://localhost:15672');
    console.log('  (Ctrl+C para encerrar o monitor)\n');
  } catch (err) {
    console.error('\n  ⚠️  Não foi possível conectar à Management API.');
    console.error(`  Erro: ${err.message}`);
    console.error('  Verifique se o plugin está habilitado:');
    console.error('    rabbitmq-plugins enable rabbitmq_management\n');
  }
}

// Executa imediatamente e repete
monitor();
setInterval(monitor, INTERVAL);

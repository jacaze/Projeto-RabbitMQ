'use strict';

require('dotenv').config();
const { createConnection } = require('../config/connection');

const TOTAL_LOGS = parseInt(process.env.TOTAL_LOGS) || 1000;
const QUEUE_NAME = process.env.QUEUE_NAME || 'logs_ingestion_queue';
const LOG_INTERVAL = parseInt(process.env.LOG_INTERVAL || '100', 10);
const MAX_IN_FLIGHT = 5000;

async function generateLog(index) {
  return {
    id: 'log_' + Date.now() + '_' + index + '_' + Math.random().toString(36).substr(2, 9),
    timestamp: new Date().toISOString(),
    level: ['INFO', 'WARN', 'ERROR'][Math.floor(Math.random() * 3)],
    service: 'service-' + (Math.floor(Math.random() * 10) + 1),
    message: 'Log message number ' + index,
    user_id: Math.floor(Math.random() * 10000),
    ip: Math.floor(Math.random() * 255) + '.' + Math.floor(Math.random() * 255) + '.' + Math.floor(Math.random() * 255) + '.' + Math.floor(Math.random() * 255),
    data: {
      duration: Math.random() * 1000,
      status: [200, 201, 400, 404, 500][Math.floor(Math.random() * 5)]
    },
    index: index
  };
}

async function startProducer() {
  const connection = await createConnection();
  const channel = await connection.createConfirmChannel();

  try {
    await channel.checkQueue(QUEUE_NAME);
    console.log('[Producer] Fila encontrada: ' + QUEUE_NAME);
  } catch (err) {
    console.error('[Producer] Fila nao existe! Execute: npm run setup');
    process.exit(1);
  }

  console.log('[Producer] Iniciando ingestao de ' + TOTAL_LOGS.toLocaleString() + ' logs...');
  const startTime = Date.now();

  let published = 0;
  let confirmed = 0;
  let inFlight = 0;

  for (let i = 1; i <= TOTAL_LOGS; i++) {
    while (inFlight >= MAX_IN_FLIGHT) {
      await new Promise(resolve => setImmediate(resolve));
    }

    const log = await generateLog(i);
    inFlight++;
    
    channel.sendToQueue(QUEUE_NAME, Buffer.from(JSON.stringify(log)), { persistent: true }, (err) => {
      inFlight--;
      if (!err) confirmed++;
    });

    published++;
    
    if (published % LOG_INTERVAL === 0) {
      const elapsed = ((Date.now() - startTime) / 1000).toFixed(1);
      const rate = Math.round(published / (Date.now() - startTime) * 1000);
      console.log('[Producer] ' + published.toLocaleString() + ' enviados | Confirmados: ' + confirmed.toLocaleString() + ' | ~' + rate + ' msg/s | ' + elapsed + 's');
    }
  }

  console.log('[Producer] Aguardando confirmacoes...');
  await channel.waitForConfirms();
  
  const totalTime = ((Date.now() - startTime) / 1000).toFixed(2);
  const avgRate = Math.round(published / totalTime);
  
  console.log('\n========================================');
  console.log('INGESTAO CONCLUIDA!');
  console.log('Total enviado: ' + published.toLocaleString());
  console.log('Confirmados: ' + confirmed.toLocaleString());
  console.log('Tempo total: ' + totalTime + 's');
  console.log('Taxa media: ~' + avgRate + ' msg/s');
  console.log('========================================\n');
  
  await channel.close();
  await connection.close();
  process.exit(0);
}

startProducer().catch(err => {
  console.error('[Producer] Erro fatal:', err.message);
  process.exit(1);
});
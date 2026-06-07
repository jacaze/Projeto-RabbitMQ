'use strict';

/**
 * worker-manager.js
 * ---------------------------------------------------------------
 * Gerenciador de workers usando o módulo nativo `cluster` do Node.js.
 *
 * Inicia N workers em paralelo (processos separados), cada um com
 * sua própria conexão TCP ao RabbitMQ. O prefetch(1) em cada worker
 * garante distribuição justa das mensagens.
 *
 * Se um worker travar ou cair, o manager detecta e reinicia
 * automaticamente, mantendo o paralelismo configurado.
 *
 * Execute:
 *   node consumer/worker-manager.js
 * ---------------------------------------------------------------
 */

require('dotenv').config();
const cluster = require('cluster');
const os      = require('os');

const WORKER_COUNT = parseInt(process.env.WORKER_COUNT || String(os.cpus().length), 10);

if (cluster.isPrimary) {
  console.log('══════════════════════════════════════════════════');
  console.log('  WORKER MANAGER — RabbitMQ Log Ingestion');
  console.log('══════════════════════════════════════════════════');
  console.log(`  CPUs disponíveis : ${os.cpus().length}`);
  console.log(`  Workers a iniciar: ${WORKER_COUNT}`);
  console.log(`  Fila             : ${process.env.QUEUE_NAME || 'logs_ingestion_queue'}`);
  console.log('══════════════════════════════════════════════════\n');

  // Mapa de ID do worker → tentativas de reinício
  const restartCount = new Map();

  function spawnWorker(id) {
    const env = { ...process.env, WORKER_ID: `worker-${id}` };
    const w   = cluster.fork(env);
    restartCount.set(w.id, (restartCount.get(w.id) || 0));

    w.on('exit', (code, signal) => {
      const restarts = restartCount.get(w.id) || 0;
      if (signal === 'SIGTERM' || signal === 'SIGINT') {
        console.log(`[Manager] Worker ${id} encerrado graciosamente.`);
        return;
      }
      console.warn(`[Manager] Worker ${id} saiu (code=${code}, signal=${signal}). Reiniciando... (tentativa ${restarts + 1})`);
      restartCount.set(w.id, restarts + 1);
      // Aguarda 1s antes de reiniciar para evitar loop rápido em caso de erro fatal
      setTimeout(() => spawnWorker(id), 1000);
    });
  }

  for (let i = 1; i <= WORKER_COUNT; i++) {
    spawnWorker(i);
  }

  process.on('SIGINT',  () => gracefulShutdown());
  process.on('SIGTERM', () => gracefulShutdown());

  function gracefulShutdown() {
    console.log('\n[Manager] Sinal de encerramento recebido. Encerrando todos os workers...');
    for (const id in cluster.workers) {
      cluster.workers[id].kill('SIGTERM');
    }
    setTimeout(() => process.exit(0), 5000);
  }

} else {
  // Processo filho: executa o worker normal
  require('./worker');
}

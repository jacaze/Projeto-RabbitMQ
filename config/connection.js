'use strict';

require('dotenv').config();
const amqp = require('amqplib');

const RABBITMQ_URL = `amqp://${process.env.RABBITMQ_USER}:${encodeURIComponent(process.env.RABBITMQ_PASS)}@${process.env.RABBITMQ_HOST}:${process.env.RABBITMQ_PORT}${process.env.RABBITMQ_VHOST === '/' ? '' : process.env.RABBITMQ_VHOST}`;

/**
 * Cria uma conexão com o RabbitMQ com retry automático.
 * Tenta reconectar até `maxRetries` vezes com backoff exponencial.
 */
async function createConnection(maxRetries = 10, delayMs = 2000) {
  for (let attempt = 1; attempt <= maxRetries; attempt++) {
    try {
      const connection = await amqp.connect(RABBITMQ_URL);

      connection.on('error', (err) => {
        console.error('[Connection] Erro na conexão RabbitMQ:', err.message);
      });

      connection.on('close', () => {
        console.warn('[Connection] Conexão com RabbitMQ encerrada.');
      });

      console.log(`[Connection] Conectado ao RabbitMQ em ${process.env.RABBITMQ_HOST}:${process.env.RABBITMQ_PORT}`);
      return connection;
    } catch (err) {
      const wait = delayMs * attempt;
      console.error(`[Connection] Tentativa ${attempt}/${maxRetries} falhou: ${err.message}. Aguardando ${wait}ms...`);
      if (attempt === maxRetries) {
        throw new Error(`Não foi possível conectar ao RabbitMQ após ${maxRetries} tentativas.`);
      }
      await new Promise((r) => setTimeout(r, wait));
    }
  }
}

module.exports = { createConnection, RABBITMQ_URL };

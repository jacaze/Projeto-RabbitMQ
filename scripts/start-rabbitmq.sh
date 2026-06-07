#!/usr/bin/env bash
# ============================================================
# start-rabbitmq.sh
# Inicia o RabbitMQ Server e aguarda estar pronto para conexões.
# ============================================================

set -euo pipefail
OS="$(uname -s)"

echo "[RabbitMQ] Iniciando servidor..."

if [ "$OS" = "Darwin" ]; then
  # macOS: tenta brew services primeiro, depois fallback direto
  if command -v brew &>/dev/null; then
    brew services start rabbitmq
  else
    rabbitmq-server -detached
  fi
elif [ "$OS" = "Linux" ]; then
  if command -v systemctl &>/dev/null; then
    sudo systemctl start rabbitmq-server
  else
    sudo service rabbitmq-server start
  fi
else
  echo "⚠️  Inicie o RabbitMQ manualmente no Windows via 'RabbitMQ Service - start'."
  exit 0
fi

echo "[RabbitMQ] Aguardando o broker ficar pronto..."
for i in $(seq 1 15); do
  if rabbitmqctl status &>/dev/null 2>&1; then
    echo "[RabbitMQ] ✅ Servidor pronto!"
    exit 0
  fi
  echo "[RabbitMQ] Tentativa $i/15 — aguardando 2s..."
  sleep 2
done

echo "[RabbitMQ] ⚠️  Timeout. Verifique os logs do RabbitMQ."
exit 1

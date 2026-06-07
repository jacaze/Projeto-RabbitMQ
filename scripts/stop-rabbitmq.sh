#!/usr/bin/env bash
# ============================================================
# stop-rabbitmq.sh
# Para o RabbitMQ Server de forma graciosa.
# ============================================================

set -euo pipefail
OS="$(uname -s)"

echo "[RabbitMQ] Encerrando servidor..."

if [ "$OS" = "Darwin" ]; then
  if command -v brew &>/dev/null; then
    brew services stop rabbitmq
  else
    rabbitmqctl stop
  fi
elif [ "$OS" = "Linux" ]; then
  if command -v systemctl &>/dev/null; then
    sudo systemctl stop rabbitmq-server
  else
    sudo service rabbitmq-server stop
  fi
else
  echo "⚠️  Pare o RabbitMQ manualmente no Windows via 'RabbitMQ Service - stop'."
  exit 0
fi

echo "[RabbitMQ] ✅ Servidor encerrado."

#!/usr/bin/env bash
# ============================================================
# install-rabbitmq.sh
# Instala o RabbitMQ localmente (sem Docker) nos sistemas:
#   - Ubuntu / Debian
#   - macOS (via Homebrew)
#
# Execute com permissões adequadas:
#   bash scripts/install-rabbitmq.sh
# ============================================================

set -euo pipefail

OS="$(uname -s)"

echo ""
echo "══════════════════════════════════════════════════"
echo "  Instalação do RabbitMQ (sem Docker)"
echo "══════════════════════════════════════════════════"
echo ""

# ── macOS ──────────────────────────────────────────────────
if [ "$OS" = "Darwin" ]; then
  if ! command -v brew &>/dev/null; then
    echo "❌ Homebrew não encontrado. Instale em: https://brew.sh"
    exit 1
  fi

  echo "📦 Instalando RabbitMQ via Homebrew..."
  brew install rabbitmq

  echo ""
  echo "✅ RabbitMQ instalado. Habilitando plugin de gerenciamento..."
  /opt/homebrew/sbin/rabbitmq-plugins enable rabbitmq_management || \
    /usr/local/sbin/rabbitmq-plugins enable rabbitmq_management

  echo ""
  echo "📋 Para iniciar:"
  echo "   brew services start rabbitmq"
  echo "   (ou: rabbitmq-server)"
  echo ""
  echo "🔑 Criando usuário admin (aguarde o servidor iniciar primeiro)..."
  echo "   Execute manualmente após iniciar o servidor:"
  echo "   rabbitmqctl add_user admin 'p@ssword'"
  echo "   rabbitmqctl set_user_tags admin administrator"
  echo "   rabbitmqctl set_permissions -p / admin '.*' '.*' '.*'"

# ── Ubuntu / Debian ────────────────────────────────────────
elif [ "$OS" = "Linux" ]; then
  if ! command -v apt-get &>/dev/null; then
    echo "❌ Este script suporta apenas Ubuntu/Debian (apt-get)."
    echo "   Para outras distros, consulte: https://www.rabbitmq.com/download.html"
    exit 1
  fi

  echo "📦 Atualizando repositórios..."
  sudo apt-get update -qq

  echo "📦 Instalando Erlang (dependência do RabbitMQ)..."
  sudo apt-get install -y erlang

  echo "📦 Instalando RabbitMQ Server..."
  sudo apt-get install -y rabbitmq-server

  echo ""
  echo "🔌 Habilitando plugin de gerenciamento..."
  sudo rabbitmq-plugins enable rabbitmq_management

  echo ""
  echo "🚀 Iniciando serviço..."
  sudo systemctl enable rabbitmq-server
  sudo systemctl start rabbitmq-server

  echo ""
  echo "🔑 Criando usuário admin..."
  sudo rabbitmqctl add_user admin 'p@ssword' || echo "Usuário já existe."
  sudo rabbitmqctl set_user_tags admin administrator
  sudo rabbitmqctl set_permissions -p / admin '.*' '.*' '.*'

  echo ""
  echo "✅ RabbitMQ instalado e rodando!"
  echo "   Painel de gerenciamento: http://localhost:15672"
  echo "   Usuário: admin | Senha: p@ssword"

# ── Windows ────────────────────────────────────────────────
else
  echo "⚠️  Sistema operacional não suportado automaticamente: $OS"
  echo ""
  echo "Para Windows, siga os passos abaixo:"
  echo ""
  echo "  1. Instale o Erlang OTP:"
  echo "     https://erlang.org/download/otp_win64_26.2.exe"
  echo ""
  echo "  2. Instale o RabbitMQ:"
  echo "     https://github.com/rabbitmq/rabbitmq-server/releases/latest"
  echo ""
  echo "  3. Habilite o plugin de gerenciamento:"
  echo "     rabbitmq-plugins enable rabbitmq_management"
  echo ""
  echo "  4. Crie o usuário admin:"
  echo "     rabbitmqctl add_user admin p@ssword"
  echo "     rabbitmqctl set_user_tags admin administrator"
  echo "     rabbitmqctl set_permissions -p / admin .* .* .*"
  echo ""
  echo "  5. Copie o arquivo config/rabbitmq.conf para:"
  echo "     C:\\Users\\<seu-usuario>\\AppData\\Roaming\\RabbitMQ\\rabbitmq.conf"
fi

echo ""
echo "══════════════════════════════════════════════════"
echo "  Próximos passos:"
echo "    1. Copie config/rabbitmq.conf para o diretório"
echo "       correto do RabbitMQ (veja o arquivo para detalhes)"
echo "    2. npm install"
echo "    3. npm run setup"
echo "    4. npm run worker:multiple   (em outro terminal)"
echo "    5. npm run producer"
echo "══════════════════════════════════════════════════"
echo ""

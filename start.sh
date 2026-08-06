#!/bin/bash
set -euo pipefail
export PORT="${PORT:-8103}"
export BIND="${BIND:-127.0.0.1}"
export DB_URL="${DB_URL:-postgres://db:db@127.0.0.1:5439/chat?sslmode=disable}"
export ENCRYPTION_KEY="${ENCRYPTION_KEY:-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=}"
export KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-127.0.0.1:9092}"
export KAFKA_ENABLED="${KAFKA_ENABLED:-true}"
export KAFKA_GROUP="${KAFKA_GROUP:-byz-agent}"
export KAFKA_TOPIC_TURNS="${KAFKA_TOPIC_TURNS:-byz.chat.turn}"
export KAFKA_TOPIC_RUNS="${KAFKA_TOPIC_RUNS:-byz.chat.run}"
export KAFKA_TOPIC_CONTEXT="${KAFKA_TOPIC_CONTEXT:-byz.chat.context}"
export KAFKA_TOPIC_CONVERSATIONS="${KAFKA_TOPIC_CONVERSATIONS:-byz.chat.conversation}"
export KAFKA_TOPIC_TOOLS="${KAFKA_TOPIC_TOOLS:-byz.agent.tool}"
export COMPACT_TOKEN_THRESHOLD="${COMPACT_TOKEN_THRESHOLD:-2500}"
export COMPACT_MIN_TURNS="${COMPACT_MIN_TURNS:-16}"
export COMPACT_TAIL_TURNS="${COMPACT_TAIL_TURNS:-10}"
export GROK_API_BASE="${GROK_API_BASE:-https://api.x.ai/v1}"
export GROK_MODEL="${GROK_MODEL:-grok-4.5}"
# Prefer Config → Chat Providers. Optional: XAI_API_KEY
# Tools: fetch_url + search with IAM client_credentials JWT
export BYZ_FETCH_URI="${BYZ_FETCH_URI:-http://127.0.0.1:8104}"
export BYZ_SEARCH_URI="${BYZ_SEARCH_URI:-http://127.0.0.1:8099}"
export BYZ_DIRECTORY_URI="${BYZ_DIRECTORY_URI:-http://127.0.0.1:8086}"
export IAM_URL="${IAM_URL:-https://iam.byzantineapp.dev}"
# export IAM_CLIENT_ID=byz-agent
# export IAM_CLIENT_SECRET=...

exec /opt/services/byz-agent/byz-agent

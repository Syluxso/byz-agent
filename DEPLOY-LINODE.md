# Deploy byz-compact on Linode

Compaction worker. Port **8103** (health only).

## Prerequisites

1. Same Postgres `chat` DB as byz-chat
2. Same `ENCRYPTION_KEY` as byz-chat (to read provider configs)
3. Topics `byz.chat.turn` and `byz.chat.context` bootstrapped
4. byz-chat redeployed with contexts schema

## Env

```bash
export PORT=8103
export BIND=127.0.0.1
export DB_URL=postgres://chat:CHAT_PASS@127.0.0.1:5432/chat?sslmode=disable
export ENCRYPTION_KEY=...base64...
export KAFKA_BOOTSTRAP=127.0.0.1:9092
export KAFKA_ENABLED=true
export KAFKA_GROUP=byz-compact
export KAFKA_TOPIC_TURNS=byz.chat.turn
export KAFKA_TOPIC_CONTEXT=byz.chat.context
export COMPACT_TOKEN_THRESHOLD=2500
export COMPACT_MIN_TURNS=16
export COMPACT_TAIL_TURNS=10
# optional fallback:
# export XAI_API_KEY=xai-...
```

| Item | Value |
|------|--------|
| Deploy dir | `/opt/services/byz-compact` |
| Binary | `byz-compact` |
| Supervisor | `byz-compact` |

## Verify

```bash
curl -s http://127.0.0.1:8103/actuator/health
# After enough turns in a conversation:
# - chat.contexts has rows
# - conversations.active_context_id set
# - Kafka byz.chat.context has context.updated
```

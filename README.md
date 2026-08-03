# byz-compact

Kafka worker that compacts chat history into `chat.contexts` snapshots. Shares the **chat** Postgres DB with byz-chat. No public gateway route required.

| Setting | Default |
|---------|---------|
| HTTP | `8103` (health / logs only) |
| DB | `postgres://db:db@127.0.0.1:5439/chat` |
| Consume | `byz.chat.turn` (group `byz-compact`) |
| Produce | `byz.chat.context` (`context.updated`) |

## Behavior

1. Consume `turn.created`
2. If uncovered turns ≥ `COMPACT_MIN_TURNS` **or** uncovered token estimate ≥ `COMPACT_TOKEN_THRESHOLD`
3. Fold turns up through `maxSeq - COMPACT_TAIL_TURNS` into a new summary (LLM)
4. Insert `chat.contexts`, set `conversations.active_context_id`
5. Emit `context.updated`

byz-chat then builds windows as: system + active summary + turns after `covers_through_seq`.

Token estimate: chars/4 (same heuristic as byz-chat).

## Config

| Env | Default |
|-----|---------|
| `PORT` | `8103` |
| `DB_URL` | `postgres://db:db@127.0.0.1:5439/chat?sslmode=disable` |
| `ENCRYPTION_KEY` | zeroed local default |
| `KAFKA_BOOTSTRAP` | `localhost:9092` |
| `KAFKA_GROUP` | `byz-compact` |
| `KAFKA_TOPIC_TURNS` | `byz.chat.turn` |
| `KAFKA_TOPIC_CONTEXT` | `byz.chat.context` |
| `COMPACT_TOKEN_THRESHOLD` | `2500` |
| `COMPACT_MIN_TURNS` | `16` |
| `COMPACT_TAIL_TURNS` | `10` |
| `XAI_API_KEY` | optional fallback |
| `GROK_MODEL` | `grok-4.5` |

For quicker local tests: `COMPACT_MIN_TURNS=4` `COMPACT_TAIL_TURNS=2` `COMPACT_TOKEN_THRESHOLD=200`.

## Deploy notes

1. Redeploy **byz-chat** first (schema: `contexts`, `token_estimate`, window load).
2. Bootstrap topic `byz.chat.context` via byz-events.
3. Deploy this service with the **same** `DB_URL` + `ENCRYPTION_KEY` as byz-chat.
4. Verify: Admin → DBs → Chat → `contexts`; Kafka peek `byz.chat.context`.

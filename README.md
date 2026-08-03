# byz-agent

Async intelligence / execution worker for Byzantine chat. Shares the **chat** Postgres DB with byz-chat. Calls the LLM, runs tool loops (future), compaction, and titles.

| Setting | Default |
|---------|---------|
| HTTP | `8103` (health / logs only) |
| DB | `postgres://db:db@127.0.0.1:5439/chat` |
| Consume | `byz.chat.turn` (group `byz-agent`) → evolving to `run.requested` |
| Produce | `byz.chat.context` (`context.updated`), `byz.chat.conversation` (`conversation.updated`) |

## Behavior (current)

### Titles
1. On `turn.created` with `role=assistant`, if title is still empty / `New conversation`:
   load early turns → LLM short title → update `chat.conversations.title` → emit `conversation.updated`
2. After each successful compaction: regenerate title from the new summary

### Compaction
1. Consume `turn.created`
2. If uncovered turns ≥ `COMPACT_MIN_TURNS` **or** uncovered token estimate ≥ `COMPACT_TOKEN_THRESHOLD`
3. Fold turns up through `maxSeq - COMPACT_TAIL_TURNS` into a new summary (LLM)
4. Insert `chat.contexts`, set `conversations.active_context_id`
5. Emit `context.updated`, then refresh title

### Target architecture
`byz-chat` accepts user turns and emits `run.requested`. This service claims runs, calls Grok (tool loop), writes assistant turns, and keeps compact/title side-effects. Admin UI uses **SSE** for run/turn progress (posts stay on normal HTTP).

## Config

| Env | Default |
|-----|---------|
| `PORT` | `8103` |
| `DB_URL` | `postgres://db:db@127.0.0.1:5439/chat?sslmode=disable` |
| `ENCRYPTION_KEY` | zeroed local default |
| `KAFKA_BOOTSTRAP` | `localhost:9092` |
| `KAFKA_GROUP` | `byz-agent` |
| `KAFKA_TOPIC_TURNS` | `byz.chat.turn` |
| `KAFKA_TOPIC_CONTEXT` | `byz.chat.context` |
| `KAFKA_TOPIC_CONVERSATIONS` | `byz.chat.conversation` |
| `COMPACT_TOKEN_THRESHOLD` | `2500` |
| `COMPACT_MIN_TURNS` | `16` |
| `COMPACT_TAIL_TURNS` | `10` |
| `XAI_API_KEY` | optional fallback |
| `GROK_MODEL` | `grok-4.5` |

For quicker local tests: `COMPACT_MIN_TURNS=4` `COMPACT_TAIL_TURNS=2` `COMPACT_TOKEN_THRESHOLD=200`.

## Deploy notes

1. New repo/pipeline: **byz-agent** (replaces byz-compact).
2. Same `DB_URL` + `ENCRYPTION_KEY` as byz-chat.
3. Supervisor program / deploy dir: `/opt/services/byz-agent`.
4. Gateway: `/agent` → `BYZ_AGENT_URI` (port 8103). Keep `/compact` alias during cutover if needed.

# byz-agent

Async intelligence / execution worker for Byzantine chat. Shares the **chat** Postgres DB with byz-chat. Calls the LLM, runs the tool loop (`fetch_url` → byz-fetch), compaction, and titles.

| Setting | Default |
|---------|---------|
| HTTP | `8103` (health / logs only) |
| DB | `postgres://db:db@127.0.0.1:5439/chat` |
| Consume | `byz.chat.turn` (group `byz-agent`) → evolving to `run.requested` |
| Produce | `byz.chat.context`, `byz.chat.conversation`, `byz.agent.tool` (`tool.completed` / `tool.failed` per tool call) |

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

### Runs / tools
`byz-chat` accepts user turns and emits `run.requested`. This service claims runs, calls Grok with tools, executes tool results, writes assistant turns, and keeps compact/title side-effects. Run steps: `grok_call` / `tool_calls` / `tool_result`. Admin UI uses **SSE** for run/turn progress.

| Tool | Backend | Scope |
|------|---------|--------|
| `fetch_url` | byz-fetch | Public web (SSRF-safe) |
| `search` | byz-search | Snippets + ids. Scope: run `organizationId` + `userId` (shared-or-mine). Model: `q` / `size`. |
| `get_document` | byz-search `GET /api/v1/documents/{id}` | Full indexed text for one hit id. Same org/user scope. Model: `id` (+ optional `maxChars`). |
| `directory_me` | byz-directory `GET /api/v1/tools/directory/me` | Public profile for chat user + org + tenant names (no UUIDs). Scope from run. |

Both tools use IAM **client_credentials** (same `IAM_CLIENT_ID` / secret). Search requires byz-search to treat the agent org as platform admin (`BYZ_ADMIN_ORGANIZATION_ID` = Byz org UUID) so agent may pass `organizationId` for the run’s customer org.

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
| `KAFKA_TOPIC_TOOLS` | `byz.agent.tool` |
| `COMPACT_TOKEN_THRESHOLD` | `2500` |
| `COMPACT_MIN_TURNS` | `16` |
| `COMPACT_TAIL_TURNS` | `10` |
| `XAI_API_KEY` | optional fallback |
| `BYZ_FETCH_URI` | `http://127.0.0.1:8104` (fetch_url tool) |
| `BYZ_SEARCH_URI` | `http://127.0.0.1:8099` (search tool) |
| `BYZ_DIRECTORY_URI` | `http://127.0.0.1:8086` (`directory_me` tool) |
| `IAM_URL` | `http://127.0.0.1:8082` — mint service JWT for tools |
| `IAM_CLIENT_ID` | confidential client (e.g. `byz-agent`) on Byz org |
| `IAM_CLIENT_SECRET` | client secret |
| `GROK_MODEL` | `grok-4.5` |

Tools enable when their URI + IAM client credentials are set. Prefer **no tenant** on the `byz-agent` IAM client so multi-tenant `tenantId` query params are accepted by byz-search.

For quicker local tests: `COMPACT_MIN_TURNS=4` `COMPACT_TAIL_TURNS=2` `COMPACT_TOKEN_THRESHOLD=200`.

## Deploy notes

1. New repo/pipeline: **byz-agent** (replaces byz-compact).
2. Same `DB_URL` + `ENCRYPTION_KEY` as byz-chat.
3. Supervisor program / deploy dir: `/opt/services/byz-agent`.
4. Gateway: `/agent` → `BYZ_AGENT_URI` (port 8103). Keep `/compact` alias during cutover if needed.

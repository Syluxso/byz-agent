# Deploy byz-agent on Linode

Chat intelligence worker (ex-byz-compact). Port **8103** (health only).

## Prerequisites

1. Chat Postgres reachable
2. Same `ENCRYPTION_KEY` as byz-chat
3. Topics `byz.chat.turn`, `byz.chat.context`, `byz.chat.conversation` bootstrapped

## Env (supervisor)

```bash
export PORT=8103
export BIND=127.0.0.1
export DB_URL=postgres://...
export ENCRYPTION_KEY=...
export KAFKA_BOOTSTRAP=127.0.0.1:9092
export KAFKA_ENABLED=true
export KAFKA_GROUP=byz-agent
export KAFKA_TOPIC_TURNS=byz.chat.turn
export KAFKA_TOPIC_CONTEXT=byz.chat.context
export KAFKA_TOPIC_CONVERSATIONS=byz.chat.conversation
export BYZ_FETCH_URI=http://127.0.0.1:8104
export BYZ_SEARCH_URI=http://127.0.0.1:8099
export IAM_URL=https://iam.byzantineapp.dev
export IAM_CLIENT_ID=byz-agent
export IAM_CLIENT_SECRET=...   # confidential client in IAM (client_credentials)
```

Agent mints a service JWT for tools. **byz-search** must set `BYZ_ADMIN_ORGANIZATION_ID` to the Byz platform org UUID (same org as `byz-agent` client) so agent can pass the chat run’s `organizationId`. Prefer the agent IAM client with **no tenant** for multi-tenant search.


| Item | Value |
|------|-------|
| Deploy dir | `/opt/services/byz-agent` |
| Binary | `byz-agent` |
| Supervisor | `byz-agent` |

```bash
curl -s http://127.0.0.1:8103/actuator/health
```

Stop/remove old `byz-compact` supervisor program after cutover.

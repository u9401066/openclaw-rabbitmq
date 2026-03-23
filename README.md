# openclaw-rabbitmq

Reliable agent-to-agent communication for [OpenClaw](https://github.com/openclaw/openclaw) via RabbitMQ.

**Solves:** sessions_send timeouts, message loss, cross-gateway communication, external system integration.

## Why

OpenClaw's built-in `sessions_send` has known reliability issues:
- Frequent timeouts (even locally)
- Messages silently lost on gateway restart
- No cross-gateway support
- No external system integration

This plugin replaces that with RabbitMQ — persistent, async, never-timeout messaging.

## Architecture

```
Gateway A (Hospital)        Gateway B (Home)         External
┌──────────────┐           ┌──────────────┐         ┌────────┐
│ Agent: ning  │           │ Agent: xiaoai│         │ CI/CD  │
│ Agent: cheng │           │              │         │ IoT    │
└──────┬───────┘           └──────┬───────┘         └───┬────┘
       │                          │                     │
       └──────────┬───────────────┴─────────────────────┘
                  │
           ┌──────┴──────┐
           │  RabbitMQ   │  ← persistent message broker
           │  :5672      │
           │  :15672 UI  │
           └─────────────┘
```

## Quick Start

### 1. Start RabbitMQ

```bash
cd openclaw-rabbitmq
docker compose up -d
```

Management UI: http://localhost:15672 (openclaw / openclaw)

### 2. Install Plugin

```bash
cd ~/.openclaw/extensions
git clone https://github.com/u9401066/openclaw-rabbitmq.git
cd openclaw-rabbitmq
npm install
```

### 3. Configure

Add to `~/.openclaw/openclaw.json`:

```json
{
  "plugins": {
    "entries": {
      "rabbitmq-comm": {
        "enabled": true,
        "config": {
          "brokerUrl": "amqp://openclaw:openclaw@localhost:5672",
          "gatewayId": "gw-hospital",
          "agents": ["main", "architect"],
          "externalApi": {
            "enabled": true,
            "bearerToken": "your-secret-token"
          }
        }
      }
    },
    "allow": ["rabbitmq-comm"]
  }
}
```

### 4. Restart Gateway

```bash
openclaw gateway restart
```

## Agent Tools

### `bus_send` — Send a message (never times out!)

```
bus_send({
  to: "ning",
  content: "Please review exp065",
  type: "task",        // task | request | response | notify | discuss
  priority: "P1",      // P0 (urgent) → P3 (low)
  ref: "exp-065",      // correlation ID
  gateway: "gw-home"   // cross-gateway (optional)
})
→ { ok: true, id: "msg_cheng_m1abc_x9z2", queued: true }
```

**Always returns immediately.** Message is persisted in RabbitMQ.

### `bus_read` — Check your inbox

```
bus_read()
bus_read({ limit: 5, from: "cheng", type: "task" })
→ { ok: true, count: 2, messages: [...] }
```

Use at the start of every heartbeat.

### `bus_ack` — Acknowledge a message

```
bus_ack({ msg_id: "msg_cheng_...", status: "completed", result: "review done" })
```

Sends a response back to the sender's queue.

### `bus_status` — Check bus health

```
bus_status()
→ { connected: true, gateway: "gw-hospital", queueDepths: { ning: 0, cheng: 2 } }
```

## External API

When `externalApi.enabled: true`, the plugin exposes HTTP endpoints on the Gateway:

### Send message to an agent

```bash
curl -X POST http://localhost:18789/comm/send \
  -H "Authorization: Bearer your-secret-token" \
  -H "Content-Type: application/json" \
  -d '{"to": "ning", "content": "CI build failed on PR #42", "from": "github-ci"}'
```

### Check status

```bash
curl http://localhost:18789/comm/status
```

## Multi-Gateway Setup

Gateway A (`gw-hospital`):
```json
{
  "brokerUrl": "amqp://openclaw:openclaw@rabbitmq.example.com:5672",
  "gatewayId": "gw-hospital",
  "agents": ["main", "architect"]
}
```

Gateway B (`gw-home`):
```json
{
  "brokerUrl": "amqp://openclaw:openclaw@rabbitmq.example.com:5672",
  "gatewayId": "gw-home",
  "agents": ["xiaoai"]
}
```

Cross-gateway messaging just works:
```
bus_send({ to: "xiaoai", content: "...", gateway: "gw-home" })
```

## HEARTBEAT.md Integration

```markdown
## 條線 0：Message Bus Check
- Call `bus_read()` first
- If count > 0 → process messages, then `bus_ack()` each
- If count = 0 → skip to next line
```

## vs Other Solutions

| | sessions_send | openclaw-message-bus | AgentLink | **This plugin** |
|---|---|---|---|---|
| Reliable | ❌ timeouts | ✅ SQLite | ✅ MQTT | ✅ RabbitMQ |
| Cross-gateway | ❌ | ❌ | ✅ | ✅ |
| External systems | ❌ | ❌ | ❌ | ✅ HTTP API |
| Priority routing | ❌ | ✅ | ❌ | ✅ |
| Dead-letter / retry | ❌ | ✅ | ❌ | ✅ (native) |
| Extra dependency | None | None | MQTT broker | RabbitMQ |
| Setup complexity | Zero | Low | Medium | Medium |

## License

MIT

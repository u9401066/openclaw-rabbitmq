# openclaw-rabbitmq

Reliable agent-to-agent communication for [OpenClaw](https://github.com/openclaw/openclaw) via RabbitMQ.

**Solves:** sessions_send timeouts, message loss, cross-gateway communication, external system integration.

## Why

OpenClaw's built-in `sessions_send` has known reliability issues:
- Frequent timeouts (even locally)
- Messages silently lost on gateway restart
- Limited cross-gateway support (needs explicit config)
- No external system integration

**However:** With proper config, `sessions_send` now works cross-gateway reliably.
This plugin (MQ) handles async task dispatch; `sessions_send` handles synchronous reply injection.
Use both together for complete coverage.

**Combined architecture (recommended):**
```
bus_send (GW2) ──→ RabbitMQ ──→ consumer
                                  │
                         isolated context
                                  │
                          sessions_send ──→ Eric's Telegram DM
                              (cross-gateway ✅)
```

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

---

## Cross-Gateway sessions_send（已驗證 2026-04-01）

`sessions_send` 在設定正確後可以跨 Gateway 發送，並直接送達對方的 Telegram DM。

### 必要設定

在 **sender** 的 config（GW2 = `~/.openclaw/openclaw2.json`）加入：

```json
{
  "tools": {
    "sessions": { "visibility": "all" },
    "agentToAgent": { "enabled": true }
  }
}
```

### 使用方式

```javascript
// 發給寧寧（GW1 main）
sessions_send({
  sessionKey: "agent:main:main",
  message: "嗨寧寧！我是晴...",
  timeoutSeconds: 30
})

// 發給星澄（GW1 architect）
sessions_send({
  sessionKey: "agent:architect:main",
  message: "嗨星澄！...",
  timeoutSeconds: 30
})
```

### Session Key 格式（ER's 三龍蝦實例）

| Session Key | 目標 |
|---|---|
| `agent:main:main` | 寧寧的 Telegram DM |
| `agent:architect:main` | 星澄的 Telegram DM |
| `agent:rescue:main` | 繪晴（自己）|
| `agent:main:telegram:group:-1003784591936` | 子平的研究天地群組 |

查詢所有 session keys：
```bash
OPENCLAW_CONFIG_PATH=/home/eric/.openclaw/openclaw.json openclaw sessions --all-agents --json
```

### 注意：`status: timeout` 不等於失敗

HTTP response timeout 是正常的。訊息已實際送達 Telegram，Eric 在 Telegram 會收到。
`reply` 欄位只會在 HTTP timeout 內有回覆時出現。

### 與 MQ 的分工

| 場景 | 工具 |
|------|------|
| 派發任務（async，不需要馬上回）| `bus_send` |
| 需要馬上得到回覆（同步）| `sessions_send` |
| 跨 Gateway 訊息，不在意即時性 | `bus_send` |
| 跨 Gateway 訊息，要回覆進同一個 Telegram 對話 | `sessions_send`（需設定）|

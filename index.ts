// openclaw-rabbitmq — Agent-to-Agent communication via RabbitMQ
//
// Matches OpenClaw plugin API (plain object export, api.pluginConfig, api.registerTool)

import type { OpenClawPluginApi } from "openclaw/plugin-sdk";
import { Type } from "@sinclair/typebox";
import amqplib from "amqplib";
import type { Channel, Connection, ConsumeMessage } from "amqplib";

// ── Types ───────────────────────────────────────────────────────────
interface PluginConfig {
  enabled?: boolean;
  brokerUrl?: string;
  gatewayId: string;
  agents?: string[];
  exchangeName?: string;
  messageTtl?: number;
  maxRetries?: number;
  externalApi?: { enabled?: boolean; bearerToken?: string };
}

interface BusMessage {
  id: string;
  from: string;
  to: string;
  content: string;
  type: "task" | "request" | "response" | "notify" | "discuss";
  priority: "P0" | "P1" | "P2" | "P3";
  ref?: string;
  reply_to?: string;
  gateway: string;
  timestamp: string;
}

// ── Globals ─────────────────────────────────────────────────────────
let conn: Connection | null = null;
let ch: Channel | null = null;
let config: PluginConfig;
let pendingMessages: Map<string, BusMessage[]> = new Map();
let ackedMessages: Set<string> = new Set();

const PRIORITY_MAP: Record<string, number> = { P0: 4, P1: 3, P2: 2, P3: 1 };
const DLX_EXCHANGE = "oc.deadletter";

// ── Helpers ─────────────────────────────────────────────────────────
function generateId(from: string): string {
  const ts = Date.now().toString(36);
  const rand = Math.random().toString(36).slice(2, 6);
  return `msg_${from}_${ts}_${rand}`;
}

function json(obj: unknown) {
  return { content: [{ type: "text" as const, text: JSON.stringify(obj) }] };
}

function queueName(agentId: string, gwId?: string): string {
  return `oc.${gwId ?? config.gatewayId}.${agentId}`;
}

// Attempt to assert a queue; if PRECONDITION_FAILED (args mismatch), delete and recreate
async function assertQueueSafe(channel: Channel, qName: string, opts: Record<string, any>): Promise<void> {
  try {
    await channel.assertQueue(qName, opts);
  } catch (err: any) {
    if (err?.message?.includes("PRECONDITION") || err?.code === 406) {
      console.warn(`[rabbitmq-comm] Queue "${qName}" has mismatched args — deleting and recreating`);
      // Channel is dead after 406; need a fresh one
      const tempCh = await conn!.createChannel();
      tempCh.on("error", () => {}); // swallow for cleanup
      try {
        await tempCh.deleteQueue(qName);
        await tempCh.close();
      } catch { /* best effort */ }
      // Reopen the main channel too (406 kills it)
      ch = await conn!.createChannel();
      ch.on("error", (e) => console.error("[rabbitmq-comm] Channel error:", e.message));
      ch.on("close", () => { ch = null; });
      await ch.assertQueue(qName, opts);
    } else {
      throw err;
    }
  }
}

let connecting = false;

async function ensureConnection(): Promise<void> {
  if (conn && ch) return;
  if (connecting) return; // prevent re-entrant connect
  connecting = true;
  try {
    const url = config.brokerUrl ?? "amqp://localhost:5672";
    conn = await amqplib.connect(url);
    ch = await conn.createChannel();

    // Channel-level error handler — prevents uncaught exceptions
    ch.on("error", (err) => { console.error("[rabbitmq-comm] Channel error:", err.message); ch = null; });
    ch.on("close", () => { ch = null; });

    await ch.assertExchange(config.exchangeName ?? "oc.direct", "direct", { durable: true });
    await ch.assertExchange(DLX_EXCHANGE, "fanout", { durable: true });
    await ch.assertQueue("oc.deadletter.queue", { durable: true });
    await ch.bindQueue("oc.deadletter.queue", DLX_EXCHANGE, "");

    const agents = config.agents ?? [];
    for (const agentId of agents) {
      const qName = queueName(agentId);
      await assertQueueSafe(ch!, qName, {
        durable: true,
        maxPriority: 4,
        arguments: {
          "x-message-ttl": config.messageTtl ?? 86400000,
          "x-dead-letter-exchange": DLX_EXCHANGE,
        },
      });
      await ch!.bindQueue(qName, config.exchangeName ?? "oc.direct", qName);
      pendingMessages.set(agentId, []);
      ch!.consume(qName, (msg: ConsumeMessage | null) => {
        if (!msg) return;
        try {
          const parsed: BusMessage = JSON.parse(msg.content.toString());
          const queue = pendingMessages.get(agentId) ?? [];
          queue.push(parsed);
          pendingMessages.set(agentId, queue);
          ch!.ack(msg);
        } catch {
          ch!.nack(msg, false, false);
        }
      }, { noAck: false });
    }

    conn.on("error", (err) => { console.error("[rabbitmq-comm] Connection error:", err.message); conn = null; ch = null; });
    conn.on("close", () => { conn = null; ch = null; });
  } finally {
    connecting = false;
  }
}

// ── Plugin ──────────────────────────────────────────────────────────
const rabbitmqPlugin = {
  id: "rabbitmq-comm",
  name: "RabbitMQ Agent Communication",
  description: "Reliable async messaging between OpenClaw agents via RabbitMQ",

  configSchema: {
    parse(value: unknown) {
      const raw = value && typeof value === "object" && !Array.isArray(value)
        ? (value as Record<string, unknown>)
        : {};
      return {
        enabled: raw.enabled !== false,
        brokerUrl: (raw.brokerUrl as string) ?? "amqp://localhost:5672",
        gatewayId: (raw.gatewayId as string) ?? "default",
        agents: (raw.agents as string[]) ?? [],
        exchangeName: (raw.exchangeName as string) ?? "oc.direct",
        messageTtl: (raw.messageTtl as number) ?? 86400000,
        maxRetries: (raw.maxRetries as number) ?? 3,
        externalApi: raw.externalApi as PluginConfig["externalApi"],
      } satisfies PluginConfig;
    },
  },

  register(api: OpenClawPluginApi) {
    const raw = api.pluginConfig && typeof api.pluginConfig === "object" && !Array.isArray(api.pluginConfig)
      ? api.pluginConfig as Record<string, unknown>
      : {};
    config = {
      enabled: raw.enabled !== false,
      brokerUrl: (raw.brokerUrl as string) ?? "amqp://localhost:5672",
      gatewayId: (raw.gatewayId as string) ?? "default",
      agents: (raw.agents as string[]) ?? [],
      exchangeName: (raw.exchangeName as string) ?? "oc.direct",
      messageTtl: (raw.messageTtl as number) ?? 86400000,
      maxRetries: (raw.maxRetries as number) ?? 3,
      externalApi: raw.externalApi as PluginConfig["externalApi"],
    };

    if (!config.enabled) return;

    ensureConnection().catch((err) => {
      api.logger.error?.(`[rabbitmq-comm] Failed to connect: ${err.message}`);
    });

    // Graceful shutdown
    const shutdown = async () => {
      api.logger.info?.("[rabbitmq-comm] Shutting down...");
      try { if (ch) await ch.close(); if (conn) await conn.close(); } catch {}
      ch = null; conn = null;
    };
    process.on("SIGINT", shutdown);
    process.on("SIGTERM", shutdown);

    // ── bus_send ─────────────────────────────────────────────────
    api.registerTool({
      name: "bus_send",
      description: `Send a message to another agent via RabbitMQ. Fire-and-forget, never times out. Works across gateways.
Usage: bus_send({ to: "main", content: "Please review exp065" })
Optional: type (task|request|response|notify|discuss), priority (P0-P3), ref, reply_to, gateway`,
      parameters: Type.Object({
        to: Type.String({ description: "Target agent ID (e.g. 'main', 'architect')" }),
        content: Type.String({ description: "Message content" }),
        type: Type.Optional(Type.String({ description: "Message type: task|request|response|notify|discuss" })),
        priority: Type.Optional(Type.String({ description: "Priority: P0 (urgent) to P3 (low)" })),
        ref: Type.Optional(Type.String({ description: "Correlation/task ID" })),
        reply_to: Type.Optional(Type.String({ description: "Message ID being replied to" })),
        gateway: Type.Optional(Type.String({ description: "Target gateway ID (omit for same gateway)" })),
        from: Type.Optional(Type.String({ description: "Sender agent ID override" })),
      }),
      async execute(_toolCallId: string, params: any) {
        try { await ensureConnection(); } catch (err: any) {
          return json({ ok: false, error: `RabbitMQ not available: ${err.message}` });
        }
        const callerAgent = params.from ?? config.agents?.[0] ?? "unknown";
        const targetGw = params.gateway ?? config.gatewayId;
        const routingKey = queueName(params.to, targetGw);
        const priority = params.priority ?? "P2";
        const msg: BusMessage = {
          id: generateId(callerAgent), from: callerAgent, to: params.to,
          content: params.content, type: params.type ?? "notify",
          priority: priority as BusMessage["priority"],
          ref: params.ref, reply_to: params.reply_to,
          gateway: config.gatewayId, timestamp: new Date().toISOString(),
        };
        ch!.publish(config.exchangeName ?? "oc.direct", routingKey,
          Buffer.from(JSON.stringify(msg)),
          { persistent: true, priority: PRIORITY_MAP[priority] ?? 2, messageId: msg.id },
        );
        return json({ ok: true, id: msg.id, queued: true, to: params.to, gateway: targetGw });
      },
    });

    // ── bus_read ─────────────────────────────────────────────────
    api.registerTool({
      name: "bus_read",
      description: `Read pending messages from your inbox. Returns messages sorted by priority.
Usage: bus_read() or bus_read({ limit: 5, from: "architect", agent: "main" })`,
      parameters: Type.Object({
        limit: Type.Optional(Type.Number({ description: "Max messages to return (default 10)" })),
        from: Type.Optional(Type.String({ description: "Filter by sender" })),
        type: Type.Optional(Type.String({ description: "Filter by message type" })),
        agent: Type.Optional(Type.String({ description: "Which agent's inbox to read (default: first configured)" })),
      }),
      async execute(_toolCallId: string, params: any) {
        const callerAgent = params.agent ?? config.agents?.[0] ?? "unknown";
        let msgs = [...(pendingMessages.get(callerAgent) ?? [])];
        if (params.from) msgs = msgs.filter((m) => m.from === params.from);
        if (params.type) msgs = msgs.filter((m) => m.type === params.type);
        msgs.sort((a, b) => (PRIORITY_MAP[b.priority] ?? 0) - (PRIORITY_MAP[a.priority] ?? 0));
        const result = msgs.slice(0, params.limit ?? 10);
        return json({ ok: true, count: result.length, messages: result,
          hint: result.length > 0 ? "Use bus_ack(msg_id) to acknowledge processed messages." : undefined });
      },
    });

    // ── bus_ack ──────────────────────────────────────────────────
    api.registerTool({
      name: "bus_ack",
      description: `Acknowledge a message. Removes it from pending and optionally sends a response to the sender.
Usage: bus_ack({ msg_id: "msg_...", status: "completed", result: "done" })`,
      parameters: Type.Object({
        msg_id: Type.String({ description: "Message ID to acknowledge" }),
        status: Type.Optional(Type.String({ description: "processing | completed | failed" })),
        result: Type.Optional(Type.String({ description: "Result summary" })),
        agent: Type.Optional(Type.String({ description: "Which agent is acking (default: first configured)" })),
      }),
      async execute(_toolCallId: string, params: any) {
        try { await ensureConnection(); } catch (err: any) {
          return json({ ok: false, error: err.message });
        }
        const callerAgent = params.agent ?? config.agents?.[0] ?? "unknown";
        const status = params.status ?? "completed";
        const myMsgs = pendingMessages.get(callerAgent) ?? [];
        const originalMsg = myMsgs.find((m) => m.id === params.msg_id);
        const originalSender = originalMsg?.from ?? "unknown";
        if (originalMsg) {
          pendingMessages.set(callerAgent, myMsgs.filter((m) => m.id !== params.msg_id));
        }
        ackedMessages.add(params.msg_id);
        // Send ack response to sender
        const ackMsg: BusMessage = {
          id: generateId(callerAgent), from: callerAgent, to: originalSender,
          content: JSON.stringify({ ack_for: params.msg_id, status, result: params.result }),
          type: "response", priority: "P1", ref: params.msg_id,
          gateway: config.gatewayId, timestamp: new Date().toISOString(),
        };
        const routingKey = queueName(originalSender);
        ch!.publish(config.exchangeName ?? "oc.direct", routingKey,
          Buffer.from(JSON.stringify(ackMsg)),
          { persistent: true, priority: PRIORITY_MAP.P1, messageId: ackMsg.id },
        );
        return json({ ok: true, acked: params.msg_id, status });
      },
    });

    // ── bus_status ───────────────────────────────────────────────
    api.registerTool({
      name: "bus_status",
      description: "Check message bus health: connection, queue depths, config.",
      parameters: Type.Object({}),
      async execute() {
        const queueDepths: Record<string, number> = {};
        for (const [agent, msgs] of pendingMessages.entries()) {
          queueDepths[agent] = msgs.length;
        }
        return json({
          ok: true, connected: conn !== null && ch !== null,
          gateway: config.gatewayId, agents: config.agents ?? [],
          queueDepths, broker: config.brokerUrl ?? "amqp://localhost:5672",
        });
      },
    });

    api.logger.info?.(`[rabbitmq-comm] Plugin registered (gateway=${config.gatewayId}, agents=${(config.agents ?? []).join(",")})`);
  },
};

export default rabbitmqPlugin;

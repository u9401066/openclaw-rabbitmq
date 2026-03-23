// openclaw-rabbitmq — Agent-to-Agent communication via RabbitMQ
//
// Thin wrapper: RabbitMQ already provides persistence, priority queues,
// dead-letter, retry, and cross-network routing. This plugin just wires
// it into OpenClaw's agent tool system.

import { definePluginEntry } from "openclaw/plugin-sdk/plugin-entry";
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
let pendingMessages: Map<string, BusMessage[]> = new Map(); // agentId → msgs
let ackedMessages: Set<string> = new Set(); // msg IDs that have been ack'd

const PRIORITY_MAP: Record<string, number> = { P0: 4, P1: 3, P2: 2, P3: 1 };
const DLX_EXCHANGE = "oc.deadletter";

// ── Helpers ─────────────────────────────────────────────────────────
function generateId(from: string): string {
  const ts = Date.now().toString(36);
  const rand = Math.random().toString(36).slice(2, 6);
  return `msg_${from}_${ts}_${rand}`;
}

function queueName(agentId: string, gwId?: string): string {
  return `oc.${gwId ?? config.gatewayId}.${agentId}`;
}

async function ensureConnection(): Promise<void> {
  if (conn && ch) return;
  const url = config.brokerUrl ?? "amqp://localhost:5672";
  conn = await amqplib.connect(url);
  ch = await conn.createChannel();

  // Main exchange (direct routing)
  await ch.assertExchange(config.exchangeName ?? "oc.direct", "direct", {
    durable: true,
  });

  // Dead-letter exchange
  await ch.assertExchange(DLX_EXCHANGE, "fanout", { durable: true });
  await ch.assertQueue("oc.deadletter.queue", { durable: true });
  await ch.bindQueue("oc.deadletter.queue", DLX_EXCHANGE, "");

  // Per-agent queues
  const agents = config.agents ?? [];
  for (const agentId of agents) {
    const qName = queueName(agentId);
    await ch.assertQueue(qName, {
      durable: true,
      maxPriority: 4,
      arguments: {
        "x-message-ttl": config.messageTtl ?? 86400000,
        "x-dead-letter-exchange": DLX_EXCHANGE,
      },
    });
    await ch.bindQueue(qName, config.exchangeName ?? "oc.direct", qName);

    // Start consuming for local agents
    pendingMessages.set(agentId, []);
    ch.consume(
      qName,
      (msg: ConsumeMessage | null) => {
        if (!msg) return;
        try {
          const parsed: BusMessage = JSON.parse(msg.content.toString());
          const queue = pendingMessages.get(agentId) ?? [];
          queue.push(parsed);
          pendingMessages.set(agentId, queue);
          ch!.ack(msg);
        } catch {
          ch!.nack(msg, false, false); // bad message → dead-letter
        }
      },
      { noAck: false },
    );
  }

  // Handle connection errors
  conn.on("error", (err) => {
    console.error("[rabbitmq-comm] Connection error:", err.message);
    conn = null;
    ch = null;
  });
  conn.on("close", () => {
    conn = null;
    ch = null;
  });
}

// ── Plugin Entry ────────────────────────────────────────────────────
export default definePluginEntry({
  id: "rabbitmq-comm",
  name: "RabbitMQ Agent Communication",
  description:
    "Reliable async messaging between OpenClaw agents via RabbitMQ",

  register(api) {
    config = api.getConfig() as PluginConfig;
    if (config.enabled === false) return;

    // Connect on startup
    ensureConnection().catch((err) => {
      console.error("[rabbitmq-comm] Failed to connect:", err.message);
    });

    // Graceful shutdown
    const shutdown = async () => {
      console.log("[rabbitmq-comm] Shutting down...");
      try {
        if (ch) await ch.close();
        if (conn) await conn.close();
      } catch { /* ignore close errors */ }
      ch = null;
      conn = null;
    };
    process.on("SIGINT", shutdown);
    process.on("SIGTERM", shutdown);

    // ── Tool: bus_send ────────────────────────────────────────────
    api.registerTool({
      name: "bus_send",
      description: `Send a message to another agent via RabbitMQ. Returns immediately (fire-and-forget). Never times out. Works across gateways.

Usage: bus_send({ to: "ning", content: "Please review exp065" })
Optional: type (task|request|response|notify|discuss), priority (P0-P3), ref, reply_to`,
      parameters: Type.Object({
        to: Type.String({ description: "Target agent ID" }),
        content: Type.String({
          description: "Message content (max 10KB)",
          maxLength: 10240,
        }),
        type: Type.Optional(
          Type.Union([
            Type.Literal("task"),
            Type.Literal("request"),
            Type.Literal("response"),
            Type.Literal("notify"),
            Type.Literal("discuss"),
          ]),
        ),
        priority: Type.Optional(
          Type.Union([
            Type.Literal("P0"),
            Type.Literal("P1"),
            Type.Literal("P2"),
            Type.Literal("P3"),
          ]),
        ),
        ref: Type.Optional(
          Type.String({ description: "Correlation/task ID" }),
        ),
        reply_to: Type.Optional(
          Type.String({ description: "Message ID being replied to" }),
        ),
        gateway: Type.Optional(
          Type.String({
            description:
              "Target gateway ID (if different from local). Omit for same-gateway.",
          }),
        ),
      }),
      async execute(toolCallId, params, context) {
        try {
          await ensureConnection();
        } catch (err: any) {
          return {
            content: [
              {
                type: "text" as const,
                text: JSON.stringify({
                  ok: false,
                  error: `RabbitMQ not available: ${err.message}`,
                }),
              },
            ],
          };
        }

        const callerAgent =
          context?.agentId ?? config.agents?.[0] ?? "unknown";
        const targetGw = params.gateway ?? config.gatewayId;
        const routingKey = queueName(params.to, targetGw);
        const priority = params.priority ?? "P2";

        const msg: BusMessage = {
          id: generateId(callerAgent),
          from: callerAgent,
          to: params.to,
          content: params.content,
          type: params.type ?? "notify",
          priority,
          ref: params.ref,
          reply_to: params.reply_to,
          gateway: config.gatewayId,
          timestamp: new Date().toISOString(),
        };

        ch!.publish(
          config.exchangeName ?? "oc.direct",
          routingKey,
          Buffer.from(JSON.stringify(msg)),
          {
            persistent: true,
            priority: PRIORITY_MAP[priority] ?? 2,
            messageId: msg.id,
            timestamp: Math.floor(Date.now() / 1000),
          },
        );

        return {
          content: [
            {
              type: "text" as const,
              text: JSON.stringify({
                ok: true,
                id: msg.id,
                queued: true,
                to: params.to,
                gateway: targetGw,
              }),
            },
          ],
        };
      },
    });

    // ── Tool: bus_read ────────────────────────────────────────────
    api.registerTool({
      name: "bus_read",
      description: `Read pending messages from your inbox. Returns messages sorted by priority.
Use at the start of each heartbeat to check for work.

Usage: bus_read()  or  bus_read({ limit: 5, from: "cheng" })`,
      parameters: Type.Object({
        limit: Type.Optional(
          Type.Number({ description: "Max messages to return", default: 10 }),
        ),
        from: Type.Optional(
          Type.String({ description: "Filter by sender agent ID" }),
        ),
        type: Type.Optional(Type.String({ description: "Filter by type" })),
      }),
      async execute(toolCallId, params, context) {
        const callerAgent =
          context?.agentId ?? config.agents?.[0] ?? "unknown";
        let msgs = pendingMessages.get(callerAgent) ?? [];

        if (params.from) {
          msgs = msgs.filter((m) => m.from === params.from);
        }
        if (params.type) {
          msgs = msgs.filter((m) => m.type === params.type);
        }

        // Sort by priority (P0 first)
        msgs.sort(
          (a, b) =>
            (PRIORITY_MAP[b.priority] ?? 0) -
            (PRIORITY_MAP[a.priority] ?? 0),
        );

        const limit = params.limit ?? 10;
        const result = msgs.slice(0, limit);

        // Don't remove — messages stay in pending until bus_ack
        // Mark as "read" but keep them

        return {
          content: [
            {
              type: "text" as const,
              text: JSON.stringify({
                ok: true,
                count: result.length,
                messages: result,
                hint: "Use bus_ack(msg_id, status) to acknowledge and remove processed messages.",
              }),
            },
          ],
        };
      },
    });

    // ── Tool: bus_ack ─────────────────────────────────────────────
    api.registerTool({
      name: "bus_ack",
      description: `Acknowledge a message (completed, failed, or processing).
The sender can query bus_status to see the ack.

Usage: bus_ack({ msg_id: "msg_cheng_...", status: "completed", result: "done" })`,
      parameters: Type.Object({
        msg_id: Type.String({ description: "Message ID to acknowledge" }),
        status: Type.Optional(
          Type.Union([
            Type.Literal("processing"),
            Type.Literal("completed"),
            Type.Literal("failed"),
          ]),
        ),
        result: Type.Optional(
          Type.String({ description: "Result summary or failure reason" }),
        ),
      }),
      async execute(toolCallId, params, context) {
        try {
          await ensureConnection();
        } catch (err: any) {
          return {
            content: [
              {
                type: "text" as const,
                text: JSON.stringify({ ok: false, error: err.message }),
              },
            ],
          };
        }

        const callerAgent =
          context?.agentId ?? config.agents?.[0] ?? "unknown";
        const status = params.status ?? "completed";

        // Find original message in pending to get the real sender
        // (don't parse msg_id — agent IDs can contain underscores)
        const myMsgs = pendingMessages.get(callerAgent) ?? [];
        const originalMsg = myMsgs.find((m) => m.id === params.msg_id);
        const originalSender = originalMsg?.from ?? "unknown";

        // Remove the ack'd message from pending
        if (originalMsg) {
          const remaining = myMsgs.filter((m) => m.id !== params.msg_id);
          pendingMessages.set(callerAgent, remaining);
        }
        ackedMessages.add(params.msg_id);

        const ackMsg: BusMessage = {
          id: generateId(callerAgent),
          from: callerAgent,
          to: originalSender,
          content: JSON.stringify({
            ack_for: params.msg_id,
            status,
            result: params.result,
          }),
          type: "response",
          priority: "P1",
          ref: params.msg_id,
          gateway: config.gatewayId,
          timestamp: new Date().toISOString(),
        };

        const routingKey = queueName(originalSender);
        ch!.publish(
          config.exchangeName ?? "oc.direct",
          routingKey,
          Buffer.from(JSON.stringify(ackMsg)),
          { persistent: true, priority: PRIORITY_MAP.P1, messageId: ackMsg.id },
        );

        return {
          content: [
            {
              type: "text" as const,
              text: JSON.stringify({
                ok: true,
                acked: params.msg_id,
                status,
              }),
            },
          ],
        };
      },
    });

    // ── Tool: bus_status ──────────────────────────────────────────
    api.registerTool({
      name: "bus_status",
      description: `Check message bus status: queue depths, connection health, recent activity.

Usage: bus_status()`,
      parameters: Type.Object({}),
      async execute() {
        const queueDepths: Record<string, number> = {};
        for (const [agent, msgs] of pendingMessages.entries()) {
          queueDepths[agent] = msgs.length;
        }

        return {
          content: [
            {
              type: "text" as const,
              text: JSON.stringify({
                ok: true,
                connected: conn !== null && ch !== null,
                gateway: config.gatewayId,
                agents: config.agents ?? [],
                queueDepths,
                broker: config.brokerUrl ?? "amqp://localhost:5672",
              }),
            },
          ],
        };
      },
    });

    // ── HTTP routes for external systems ──────────────────────────
    if (config.externalApi?.enabled) {
      api.registerHttpRoute({
        method: "POST",
        path: "/comm/send",
        handler: async (req, res) => {
          const authHeader = req.headers.authorization;
          const expectedToken = config.externalApi?.bearerToken;
          if (
            expectedToken &&
            authHeader !== `Bearer ${expectedToken}`
          ) {
            res.status(401).json({ error: "Unauthorized" });
            return;
          }

          try {
            await ensureConnection();
            const body = req.body as {
              to: string;
              content: string;
              type?: string;
              priority?: string;
              from?: string;
            };

            const msg: BusMessage = {
              id: generateId(body.from ?? "external"),
              from: body.from ?? "external",
              to: body.to,
              content: body.content,
              type: (body.type as BusMessage["type"]) ?? "notify",
              priority: (body.priority as BusMessage["priority"]) ?? "P2",
              gateway: "external",
              timestamp: new Date().toISOString(),
            };

            const routingKey = queueName(body.to);
            ch!.publish(
              config.exchangeName ?? "oc.direct",
              routingKey,
              Buffer.from(JSON.stringify(msg)),
              { persistent: true, priority: 2, messageId: msg.id },
            );

            res.json({ ok: true, id: msg.id });
          } catch (err: any) {
            res.status(500).json({ error: err.message });
          }
        },
      });

      api.registerHttpRoute({
        method: "GET",
        path: "/comm/status",
        handler: async (_req, res) => {
          const queueDepths: Record<string, number> = {};
          for (const [agent, msgs] of pendingMessages.entries()) {
            queueDepths[agent] = msgs.length;
          }
          res.json({
            connected: conn !== null,
            gateway: config.gatewayId,
            agents: config.agents,
            queueDepths,
          });
        },
      });

      // Read pending messages for a specific agent (external polling)
      api.registerHttpRoute({
        method: "GET",
        path: "/comm/read/:agent",
        handler: async (req, res) => {
          const authHeader = req.headers.authorization;
          const expectedToken = config.externalApi?.bearerToken;
          if (expectedToken && authHeader !== `Bearer ${expectedToken}`) {
            res.status(401).json({ error: "Unauthorized" });
            return;
          }
          const agentId = (req as any).params?.agent;
          const msgs = pendingMessages.get(agentId) ?? [];
          res.json({ ok: true, count: msgs.length, messages: msgs });
        },
      });
    }
  },
});

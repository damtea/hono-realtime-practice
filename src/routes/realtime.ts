import { zValidator } from "@hono/zod-validator";
import { randomUUIDv7, ServerWebSocket } from "bun";
import { Hono } from "hono";
import { upgradeWebSocket } from "hono/bun";
import z from "zod";
import { server } from "..";
const MAX_USERS_PER_TOPIC = 2;
const realtimeRoute = new Hono();
const topicConnections = new Map<string, Map<string, ServerWebSocket>>();
export default realtimeRoute
  .get(
    "/subscribe/:topic/:client_id",
    zValidator(
      "param",
      z.object({
        topic: z.string(),
        client_id: z.string(),
      })
    ),
    upgradeWebSocket((c) => {
      const { topic, client_id } = c.req.param();
      return {
        onOpen(_, ws) {
          const rawWs = ws.raw as ServerWebSocket;
          if (!client_id) {
            console.error(`No client_id provided for topic '${topic}'`);
            rawWs.close(1008, "client_id is required");
            return;
          }

          // Check if topic has reached user limit
          const topicUsers = topicConnections.get(topic) || new Map();
          if (topicUsers.size >= MAX_USERS_PER_TOPIC) {
            rawWs.close(1008, "Room is full");
            return;
          }
          rawWs.subscribe(topic);
          if (!topicConnections.has(topic)) {
            topicConnections.set(topic, new Map());
          }
          //   topicConnections.get(topic)!.add(rawWs);
          topicConnections.get(topic)!.set(client_id, rawWs);
          const onlineUsers = Array.from(topicConnections.get(topic)!.keys());

          rawWs.send(
            JSON.stringify({
              type: "online_users",
              users: onlineUsers,
            })
          );
          server.publish(
            topic,
            JSON.stringify({
              type: "online_users",
              users: onlineUsers,
            })
          );
          // console.log(
          //   `Subscribed and Connected to '${topic}. ID: ${client_id}'`
          // );
        },
        onMessage(event, ws) {
          const rawWs = ws.raw as ServerWebSocket;
          try {
            const data = JSON.parse(event.data as string);
            if (
              data.type === "typing" &&
              data.client_id &&
              typeof data.isTyping === "boolean"
            ) {
              // Broadcast typing event to all subscribers except the sender
              topicConnections.get(topic)?.forEach((clientWs) => {
                if (clientWs !== rawWs) {
                  clientWs.send(
                    JSON.stringify({
                      type: "typing",
                      client_id: data.client_id,
                      isTyping: data.isTyping,
                    })
                  );
                }
              });
            }
          } catch (error) {
            console.error(
              `WebSocket message error for topic '${topic}':`,
              error
            );
          }
        },
        onClose(_, ws) {
          const rawWs = ws.raw as ServerWebSocket;
          rawWs.unsubscribe(topic);
          const clientMap = topicConnections.get(topic);
          let disconnectedClientId: string | undefined;
          if (clientMap) {
            for (const [client_id, clientWs] of Array.from(
              clientMap.entries()
            )) {
              if (clientWs === rawWs) {
                disconnectedClientId = client_id;
                clientMap.delete(client_id);
                break;
              }
            }
            if (clientMap.size === 0) {
              topicConnections.delete(topic);
            }
          }

          // Broadcast updated online users
          const onlineUsers = Array.from(clientMap?.keys() || []);
          server.publish(
            topic,
            JSON.stringify({
              type: "online_users",
              users: onlineUsers,
            })
          );
        },
      };
    })
  )
  .post(
    "/send-message",
    zValidator(
      "json",
      z.object({
        client_id: z.string(),
        topic: z.string(),
        message: z.string(),
      })
    ),
    (c) => {
      const { topic, ...message } = c.req.valid("json");
      server.publish(
        topic,
        JSON.stringify({
          ...message,
          message_id: randomUUIDv7(),
          created_at: new Date(),
          type: "message",
        })
      );
      return c.json({
        message: "Message Sent",
      });
    }
  );

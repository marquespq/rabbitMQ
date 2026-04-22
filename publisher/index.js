const express = require("express");
const {
  assertPublisherTopology,
  closeAmqpResources,
  config,
  connectWithRetry,
  publishJson,
} = require("../shared/amqp");
const { log } = require("../shared/logger");
const { registerGracefulShutdown } = require("../shared/shutdown");

const serviceName = "publisher";
const app = express();

app.use(express.json());

function validateOrderPayload(payload) {
  if (!payload || typeof payload !== "object") {
    return "Payload must be a JSON object.";
  }

  if (!Number.isInteger(payload.orderId)) {
    return "orderId must be an integer.";
  }

  if (typeof payload.user !== "string" || payload.user.trim().length === 0) {
    return "user must be a non-empty string.";
  }

  if (typeof payload.total !== "number" || Number.isNaN(payload.total)) {
    return "total must be a valid number.";
  }

  return null;
}

function buildOrderEvent(payload) {
  return {
    orderId: payload.orderId,
    user: payload.user,
    total: payload.total,
    eventName: "order.created",
    createdAt: new Date().toISOString(),
  };
}

async function bootstrap() {
  const connection = await connectWithRetry(serviceName);
  const channel = await connection.createConfirmChannel();
  await assertPublisherTopology(channel);
  let server;

  // In pub/sub, the publisher sends an event to an exchange and RabbitMQ fans it out to all bound queues.
  async function publishOrderEvent(event, exchange, routingKey) {
    const messageId = `order-${event.orderId}-${Date.now()}`;
    publishJson(channel, exchange, routingKey, event, {
      type: event.eventName,
      messageId,
      timestamp: Date.now(),
      headers: {
        eventName: event.eventName,
      },
    });

    await channel.waitForConfirms();
    return messageId;
  }

  app.post("/orders", async (request, response) => {
    const validationError = validateOrderPayload(request.body);

    if (validationError) {
      response.status(400).json({ error: validationError });
      return;
    }

    const event = buildOrderEvent(request.body);

    try {
      const messageId = await publishOrderEvent(event, config.exchangeName, "");

      log(
        serviceName,
        `Published ${event.eventName} to fanout exchange ${config.exchangeName}.`,
        event,
      );
      response.status(202).json({
        status: "published",
        exchange: config.exchangeName,
        messageId,
        event,
      });
    } catch (error) {
      log(serviceName, "Failed to publish order.created event.", error.message);
      response.status(500).json({ error: "Could not publish message." });
    }
  });

  app.post("/orders/topic", async (request, response) => {
    const validationError = validateOrderPayload(request.body);

    if (validationError) {
      response.status(400).json({ error: validationError });
      return;
    }

    const event = buildOrderEvent(request.body);

    try {
      const messageId = await publishOrderEvent(
        event,
        config.topicExchangeName,
        event.eventName,
      );

      log(
        serviceName,
        `Published ${event.eventName} to topic exchange ${config.topicExchangeName}.`,
        event,
      );
      response.status(202).json({
        status: "published",
        exchange: config.topicExchangeName,
        routingKey: event.eventName,
        messageId,
        event,
      });
    } catch (error) {
      log(serviceName, "Failed to publish topic message.", error.message);
      response.status(500).json({ error: "Could not publish topic message." });
    }
  });

  app.get("/health", (_request, response) => {
    response.json({ status: "ok" });
  });

  server = app.listen(config.publisherPort, () => {
    log(serviceName, `HTTP server listening on port ${config.publisherPort}.`);
  });

  registerGracefulShutdown(serviceName, async () => {
    await new Promise((resolve, reject) => {
      server.close((error) => {
        if (error) {
          reject(error);
          return;
        }

        resolve();
      });
    });

    await closeAmqpResources(channel, connection, serviceName);
  });
}

bootstrap().catch((error) => {
  log(serviceName, "Publisher bootstrap failed.", error);
  process.exit(1);
});

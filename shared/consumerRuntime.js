const {
  assertConsumerTopology,
  closeAmqpResources,
  config,
  connectWithRetry,
  publishJson,
} = require("./amqp");
const { log } = require("./logger");
const { registerGracefulShutdown } = require("./shutdown");

function parseMessage(message) {
  return JSON.parse(message.content.toString("utf-8"));
}

async function moveToRetry(channel, retryQueueName, payload, headers) {
  publishJson(channel, "", retryQueueName, payload, {
    headers,
  });
}

async function moveToDeadLetter(
  channel,
  deadLetterExchange,
  deadLetterQueueName,
  payload,
  headers,
) {
  publishJson(channel, deadLetterExchange, deadLetterQueueName, payload, {
    headers,
  });
}

async function startConsumer({ serviceName, queueName, onMessage }) {
  const connection = await connectWithRetry(serviceName);
  const channel = await connection.createChannel();
  const { retryQueueName, deadLetterQueueName } = await assertConsumerTopology(
    channel,
    queueName,
  );

  await channel.prefetch(config.prefetch);
  log(serviceName, `Waiting for messages on ${queueName}.`);

  registerGracefulShutdown(serviceName, async () => {
    await closeAmqpResources(channel, connection, serviceName);
  });

  await channel.consume(
    queueName,
    async (message) => {
      if (!message) {
        return;
      }

      let payload;

      try {
        payload = parseMessage(message);
      } catch (error) {
        log(
          serviceName,
          "Invalid JSON payload. Sending message to DLQ.",
          error.message,
        );

        await moveToDeadLetter(
          channel,
          config.deadLetterExchange,
          deadLetterQueueName,
          {
            rawContent: message.content.toString("utf-8"),
            error: "Invalid JSON payload",
            failedAt: new Date().toISOString(),
          },
          {
            ...(message.properties.headers || {}),
            "x-error": "invalid-json",
          },
        );

        channel.ack(message);
        return;
      }

      const headers = message.properties.headers || {};
      const currentRetryCount = Number(headers["x-retry-count"] || 0);

      try {
        await onMessage(payload, {
          headers,
          retryCount: currentRetryCount,
        });

        channel.ack(message);
      } catch (error) {
        const nextRetryCount = currentRetryCount + 1;

        try {
          if (nextRetryCount <= config.maxRetries) {
            await moveToRetry(channel, retryQueueName, payload, {
              ...headers,
              "x-error": error.message,
              "x-retry-count": nextRetryCount,
            });

            log(
              serviceName,
              `Retry ${nextRetryCount}/${config.maxRetries} scheduled for order ${payload.orderId}.`,
            );
          } else {
            await moveToDeadLetter(
              channel,
              config.deadLetterExchange,
              deadLetterQueueName,
              {
                ...payload,
                error: error.message,
                failedAt: new Date().toISOString(),
              },
              {
                ...headers,
                "x-error": error.message,
                "x-retry-count": nextRetryCount,
              },
            );

            log(
              serviceName,
              `Message moved to DLQ after ${config.maxRetries} retries.`,
              payload,
            );
          }

          channel.ack(message);
        } catch (retryError) {
          log(
            serviceName,
            "Failed to persist retry or DLQ message. Requeueing original message.",
            retryError.message,
          );
          channel.nack(message, false, true);
        }
      }
    },
    {
      noAck: false,
    },
  );
}

module.exports = {
  startConsumer,
};

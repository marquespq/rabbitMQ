const amqp = require("amqplib");
const { config } = require("./config");
const { log } = require("./logger");

function wait(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function connectWithRetry(serviceName) {
  let attempt = 0;

  while (true) {
    attempt += 1;

    try {
      log(
        serviceName,
        `Connecting to RabbitMQ at ${config.rabbitmqUrl}. Attempt ${attempt}.`,
      );
      const connection = await amqp.connect(config.rabbitmqUrl);

      connection.on("error", (error) => {
        log(serviceName, "RabbitMQ connection error.", error.message);
      });

      connection.on("close", () => {
        log(serviceName, "RabbitMQ connection closed.");
      });

      log(serviceName, "Connected to RabbitMQ.");
      return connection;
    } catch (error) {
      log(
        serviceName,
        "RabbitMQ not ready yet. Retrying shortly.",
        error.message,
      );
      await wait(3000);
    }
  }
}

async function assertPublisherTopology(channel) {
  // Exchange is the broker-side routing point. Publishers send events to it instead of targeting queues directly.
  await channel.assertExchange(config.exchangeName, "fanout", {
    durable: true,
  });
  await channel.assertExchange(config.topicExchangeName, "topic", {
    durable: true,
  });
}

async function assertConsumerTopology(channel, queueName) {
  const retryQueueName = `${queueName}.retry`;
  const deadLetterQueueName = `${queueName}.dlq`;

  // Queue stores messages until a consumer is ready to process them.
  await channel.assertExchange(config.exchangeName, "fanout", {
    durable: true,
  });
  await channel.assertExchange(config.topicExchangeName, "topic", {
    durable: true,
  });
  await channel.assertExchange(config.deadLetterExchange, "direct", {
    durable: true,
  });

  await channel.assertQueue(queueName, {
    durable: true,
    arguments: {
      "x-dead-letter-exchange": config.deadLetterExchange,
      "x-dead-letter-routing-key": deadLetterQueueName,
    },
  });

  await channel.assertQueue(retryQueueName, {
    durable: true,
    arguments: {
      "x-message-ttl": config.retryDelayMs,
      "x-dead-letter-exchange": "",
      "x-dead-letter-routing-key": queueName,
    },
  });

  await channel.assertQueue(deadLetterQueueName, { durable: true });

  // Binding links an exchange to a queue. In pub/sub, each service keeps its own queue and receives its own copy.
  await channel.bindQueue(queueName, config.exchangeName, "");
  await channel.bindQueue(queueName, config.topicExchangeName, "order.*");
  await channel.bindQueue(
    deadLetterQueueName,
    config.deadLetterExchange,
    deadLetterQueueName,
  );

  return {
    retryQueueName,
    deadLetterQueueName,
  };
}

function publishJson(channel, exchange, routingKey, payload, options = {}) {
  const buffer = Buffer.from(JSON.stringify(payload));

  return channel.publish(exchange, routingKey, buffer, {
    persistent: true,
    contentType: "application/json",
    ...options,
  });
}

async function closeAmqpResources(channel, connection, serviceName) {
  if (channel) {
    await channel.close();
    log(serviceName, "AMQP channel closed.");
  }

  if (connection) {
    await connection.close();
    log(serviceName, "AMQP connection closed.");
  }
}

module.exports = {
  assertConsumerTopology,
  assertPublisherTopology,
  closeAmqpResources,
  config,
  connectWithRetry,
  publishJson,
};

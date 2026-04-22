const config = {
  rabbitmqUrl: process.env.RABBITMQ_URL || "amqp://guest:guest@rabbitmq:5672",
  exchangeName: process.env.ORDERS_EXCHANGE || "orders",
  topicExchangeName: process.env.ORDERS_TOPIC_EXCHANGE || "orders.topic",
  deadLetterExchange: process.env.DEAD_LETTER_EXCHANGE || "orders.dlx",
  publisherPort: Number(process.env.PORT || 3000),
  retryDelayMs: Number(process.env.RETRY_DELAY_MS || 5000),
  maxRetries: Number(process.env.MAX_RETRIES || 3),
  prefetch: Number(process.env.PREFETCH || 10),
};

module.exports = {
  config,
};

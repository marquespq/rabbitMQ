# RabbitMQ Pub/Sub PoC

This Proof of Concept implements a publish/subscribe flow with Node.js, RabbitMQ, and Docker Compose.

## Services

- publisher: Express API that publishes order events
- email-consumer: simulates email delivery
- logger-consumer: logs the full payload
- analytics-consumer: tracks how many messages were processed
- rabbitmq: broker with management UI

## Architecture Notes

- The publisher sends messages to the fanout exchange `orders`
- Each consumer has its own durable queue, so every service receives an independent copy of the event
- The same queues are also bound to the topic exchange `orders.topic` with `order.*` for the bonus topic flow
- Retry is handled with a dedicated retry queue per consumer and a TTL-based delay
- Failed messages move to a dead-letter queue after the retry limit is reached

## Run

```bash
docker compose up --build
```

## Test The Fanout Flow

```bash
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -d '{"orderId":123,"user":"Gabriel","total":99.90}'
```

## Test The Topic Flow

```bash
curl -X POST http://localhost:3000/orders/topic \
  -H "Content-Type: application/json" \
  -d '{"orderId":124,"user":"Gabriel","total":149.90}'
```

## Endpoints And Ports

- Publisher API: http://localhost:3000
- RabbitMQ AMQP: amqp://localhost:5672
- RabbitMQ Management UI: http://localhost:15672
- RabbitMQ default credentials: guest / guest

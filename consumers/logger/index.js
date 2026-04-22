const { startConsumer } = require("../../shared/consumerRuntime");
const { log } = require("../../shared/logger");

const serviceName = "logger-consumer";

startConsumer({
  serviceName,
  queueName: "orders.logger.queue",
  async onMessage(payload) {
    log(serviceName, "Received full event payload.", payload);
  },
}).catch((error) => {
  log(serviceName, "Consumer bootstrap failed.", error);
  process.exit(1);
});

const { startConsumer } = require("../../shared/consumerRuntime");
const { log } = require("../../shared/logger");

const serviceName = "analytics-consumer";
let processedMessages = 0;

startConsumer({
  serviceName,
  queueName: "orders.analytics.queue",
  async onMessage(payload) {
    processedMessages += 1;
    log(
      serviceName,
      `Processed messages: ${processedMessages}. Latest order ${payload.orderId}.`,
    );
  },
}).catch((error) => {
  log(serviceName, "Consumer bootstrap failed.", error);
  process.exit(1);
});

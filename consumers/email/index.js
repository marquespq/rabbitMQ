const { startConsumer } = require("../../shared/consumerRuntime");
const { log } = require("../../shared/logger");

const serviceName = "email-consumer";

startConsumer({
  serviceName,
  queueName: "orders.email.queue",
  async onMessage(payload) {
    log(serviceName, `Sending email for order ${payload.orderId}`);
  },
}).catch((error) => {
  log(serviceName, "Consumer bootstrap failed.", error);
  process.exit(1);
});

const { log } = require("./logger");

function registerGracefulShutdown(serviceName, cleanup) {
  let shuttingDown = false;

  async function shutdown(signal, exitCode) {
    if (shuttingDown) {
      return;
    }

    shuttingDown = true;
    log(serviceName, `Received ${signal}. Shutting down gracefully.`);

    try {
      await cleanup();
    } catch (error) {
      log(serviceName, "Cleanup failed during shutdown.", error);
      process.exit(1);
      return;
    }

    process.exit(exitCode);
  }

  ["SIGINT", "SIGTERM"].forEach((signal) => {
    process.on(signal, () => {
      void shutdown(signal, 0);
    });
  });

  process.on("uncaughtException", (error) => {
    log(serviceName, "Uncaught exception detected.", error);
    void shutdown("uncaughtException", 1);
  });

  process.on("unhandledRejection", (reason) => {
    log(serviceName, "Unhandled promise rejection detected.", reason);
    void shutdown("unhandledRejection", 1);
  });
}

module.exports = {
  registerGracefulShutdown,
};

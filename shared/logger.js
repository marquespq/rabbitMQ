function log(serviceName, message, data) {
  const timestamp = new Date().toISOString();

  if (typeof data === "undefined") {
    console.log(`[${timestamp}] [${serviceName}] ${message}`);
    return;
  }

  console.log(`[${timestamp}] [${serviceName}] ${message}`, data);
}

module.exports = {
  log,
};

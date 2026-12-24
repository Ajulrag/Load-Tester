import { createApp } from './app.js';
import { config } from './config.js';
import { closeDatabase, verifyDatabaseConnection } from './db.js';
import { connectKafkaProducer, disconnectKafkaProducer } from './kafka.js';

async function start(): Promise<void> {
  console.log('Connecting to MySQL...');
  await verifyDatabaseConnection();
  console.log(`MySQL connected (${config.DB_HOST}:${config.DB_PORT}/${config.DB_NAME})`);

  console.log('Connecting to Redpanda/Kafka producer...');
  await connectKafkaProducer();
  console.log(`Kafka producer connected (brokers: ${config.KAFKA_BROKERS.join(', ')})`);

  const app = createApp();
  const server = app.listen(config.PORT, () => {
    console.log(`Submission API listening on http://localhost:${config.PORT}`);
    console.log('Endpoints:');
    console.log('  POST /submissions');
    console.log('  GET  /forms/:form_id/submissions?page=1');
    console.log('  GET  /forms/:form_id/stats');
    console.log('  GET  /health');
  });

  // Increase keep-alive timeouts slightly above default client pools so load
  // testers reusing HTTP connections do not hit premature socket resets.
  server.keepAliveTimeout = 65_000;
  server.headersTimeout = 66_000;

  let shuttingDown = false;
  const shutdown = async (signal: string): Promise<void> => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`\nReceived ${signal}. Shutting down gracefully...`);

    await new Promise<void>((resolve) => server.close(() => resolve()));
    await disconnectKafkaProducer().catch((err) =>
      console.error('Error disconnecting Kafka producer:', err)
    );
    await closeDatabase().catch((err) =>
      console.error('Error closing MySQL pool:', err)
    );

    console.log('Shutdown complete.');
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
}

start().catch((err) => {
  console.error('Failed to start Submission API:', err);
  process.exit(1);
});

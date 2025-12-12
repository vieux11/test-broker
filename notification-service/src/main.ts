import { NestFactory } from '@nestjs/core';
import { MicroserviceOptions, Transport } from '@nestjs/microservices';
import { AppModule } from './app.module';
import { Logger } from '@nestjs/common';

async function bootstrap() {
  const logger = new Logger('KafkaConsumer');

  logger.log('🚀 Starting Consumer Service...');

  let app;
  let retries = 0;
  const maxRetries = 15;

  while (retries < maxRetries) {
    try {
      app = await NestFactory.createMicroservice<MicroserviceOptions>(
        AppModule,
        {
          transport: Transport.KAFKA,
          options: {
            client: {
              brokers: ['localhost:9092'],
              clientId: 'consumer-service',
              logLevel: 0, // Supprime les logs KafkaJS
            },
            consumer: {
              groupId: `consumer-group-${Date.now()}`, // Unique pour éviter les conflits
              allowAutoTopicCreation: true, // IMPORTANT: autorise la création auto
              sessionTimeout: 30000,
              heartbeatInterval: 3000,
              retry: {
                initialRetryTime: 300,
                retries: 8,
              },
            },
            subscribe: {
              fromBeginning: false,
            },
            run: {
              autoCommit: false,
            },
          },
        },
      );

      await app.listen();
      logger.log('✅ Consumer Service is listening to Kafka');
      logger.log('👂 Topics: quickstart.events, user.events');
      break;
    } catch (error) {
      retries++;
      logger.warn(`Attempt ${retries}/${maxRetries} failed: ${error.message}`);

      if (retries >= maxRetries) {
        logger.error('❌ Failed to start after multiple attempts');
        throw error;
      }

      // Attente progressive
      await new Promise((resolve) => setTimeout(resolve, 2000 * retries));
    }
  }

  // Gestion propre de l'arrêt
  process.on('SIGINT', async () => {
    logger.log('🛑 Shutting down gracefully...');
    await app.close();
    process.exit(0);
  });

  process.on('SIGTERM', async () => {
    logger.log('🛑 Terminating gracefully...');
    await app.close();
    process.exit(0);
  });
}

bootstrap().catch((error) => {
  console.error('🚨 Fatal error during bootstrap:', error);
  process.exit(1);
});

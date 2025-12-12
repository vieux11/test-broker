import { Injectable, Logger, OnModuleInit } from '@nestjs/common';
import { Kafka, Producer, Admin, logLevel } from 'kafkajs';

@Injectable()
export class AppService implements OnModuleInit {
  private readonly logger = new Logger(AppService.name);
  private kafka: Kafka;
  private producer: Producer;

  constructor() {
    // Configuration Kafka avec retry automatique
    this.kafka = new Kafka({
      clientId: 'producer-service',
      brokers: ['localhost:9092'],
      logLevel: logLevel.WARN,
      retry: {
        initialRetryTime: 100,
        retries: 10,
      },
    });

    this.producer = this.kafka.producer();
  }

  async onModuleInit() {
    await this.initializeKafka();
  }

  private async initializeKafka() {
    let retries = 0;
    const maxRetries = 20;

    while (retries < maxRetries) {
      try {
        await this.producer.connect();
        this.logger.log('✅ Producer connected to Kafka');

        // Vérifier/créer le topic automatiquement
        await this.ensureTopicExists();
        break;
      } catch (error) {
        retries++;
        this.logger.warn(
          `Attempt ${retries}/${maxRetries} - Kafka not ready: ${error.message}`,
        );

        if (retries >= maxRetries) {
          this.logger.error(
            'Failed to connect to Kafka after multiple attempts',
          );
          throw error;
        }

        // Attente exponentielle
        await new Promise((resolve) =>
          setTimeout(resolve, Math.min(1000 * Math.pow(2, retries), 10000)),
        );
      }
    }
  }

  private async ensureTopicExists() {
    const admin = this.kafka.admin();

    try {
      await admin.connect();

      const topics = [
        {
          topic: 'quickstart.events',
          numPartitions: 3,
          replicationFactor: 1,
        },
        {
          topic: 'user.events',
          numPartitions: 2,
          replicationFactor: 1,
        },
      ];

      // Créer les topics s'ils n'existent pas
      await admin.createTopics({
        topics,
        waitForLeaders: true,
      });

      this.logger.log('📝 Topics verified/created');
      await admin.disconnect();
    } catch (error) {
      this.logger.warn(
        `Could not create topics (might already exist): ${error.message}`,
      );
      // On continue même si les topics existent déjà
    }
  }

  async sendMessage(payload: any): Promise<string> {
    const message = {
      id: Date.now().toString(),
      type: 'USER_ACTION',
      timestamp: new Date().toISOString(),
      payload,
    };

    try {
      await this.producer.send({
        topic: 'quickstart.events',
        messages: [
          {
            key: payload.userId || 'default',
            value: JSON.stringify(message),
          },
        ],
      });

      this.logger.log(`📤 Message sent: ${message.id}`);
      return `Message sent with id: ${message.id}`;
    } catch (error) {
      this.logger.error('Failed to send message:', error);
      throw new Error(`Failed to send message: ${error.message}`);
    }
  }

  async onModuleDestroy() {
    await this.producer.disconnect();
  }
}

import { Controller, Logger } from '@nestjs/common';
import {
  EventPattern,
  Payload,
  Ctx,
  KafkaContext,
} from '@nestjs/microservices';
import { AppService } from './app.service';

@Controller()
export class AppController {
  private readonly logger = new Logger(AppController.name);

  constructor(private readonly appService: AppService) {}

  @EventPattern('quickstart.events')
  async handleQuickstartEvent(
    @Payload() message: any,
    @Ctx() context: KafkaContext,
  ) {
    this.logger.log(`📥 Received event: ${message.type || 'unknown'}`);

    // Log des métadonnées Kafka
    try {
      const topic = context.getTopic();
      const partition = context.getPartition();
      const offset = context.getMessage().offset;

      this.logger.debug(
        `Topic: ${topic}, Partition: ${partition}, Offset: ${offset}`,
      );
    } catch (error) {
      // Ignore si on ne peut pas récupérer les métadonnées
    }

    // Délégation au service
    return this.appService.handleQuickstartEvent(message);
  }

  @EventPattern('user.events')
  async handleUserEvent(@Payload() message: any, @Ctx() context: KafkaContext) {
    this.logger.log(`👤 User event: ${message.action || 'unknown'}`);
    return this.appService.handleUserEvent(message);
  }
}

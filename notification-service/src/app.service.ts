import { Injectable, Logger } from '@nestjs/common';

@Injectable()
export class AppService {
  private readonly logger = new Logger(AppService.name);
  private messageCount = 0;

  handleQuickstartEvent(message: any) {
    this.messageCount++;

    this.logger.log(`🎯 Processing event #${this.messageCount}`);
    this.logger.debug('Payload:', message);

    // Simulation de traitement
    return new Promise<void>((resolve) => {
      setTimeout(() => {
        this.logger.log(`✅ Event ${message.id || 'unknown'} processed`);
        resolve();
      }, 300);
    });
  }

  handleUserEvent(message: any) {
    this.logger.log(`👤 Processing user event: ${message.userId}`);

    // Logique métier pour les événements utilisateur
    if (message.action === 'LOGIN') {
      this.logger.log(`🔐 User ${message.userId} logged in`);
    } else if (message.action === 'LOGOUT') {
      this.logger.log(`🚪 User ${message.userId} logged out`);
    }

    return { processed: true, userId: message.userId };
  }
}

import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  await app.listen(process.env.PORT ?? 3000);
  console.log('🚀 Producer Service running on http://localhost:3000');
  console.log('📤 Will send messages to Kafka topic: "quickstart.events"');
}
bootstrap();

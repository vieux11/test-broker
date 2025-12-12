import { Controller, Post, Body, Get } from '@nestjs/common';
import { AppService } from './app.service';

@Controller()
export class AppController {
  constructor(private readonly appService: AppService) {}

  @Post('send')
  async sendMessage(@Body() body: any) {
    return this.appService.sendMessage(body);
  }

  @Get('test')
  async test() {
    // Message test automatique
    return this.appService.sendMessage({
      userId: 'test-user',
      action: 'BUTTON_CLICK',
      page: '/dashboard',
      metadata: { test: true },
    });
  }
}
// Order Service - Main Entry Point
// This service:
// 1. Provides REST API for creating orders
// 2. Consumes Kafka events from inventory.events and payment.events
// 3. Writes to its own database (order_db)
// 4. Writes events to outbox table (CDC by Debezium)

import { NestFactory } from '@nestjs/core';
import { Logger } from '@nestjs/common';
import { MicroserviceOptions, Transport } from '@nestjs/microservices';
import { AppModule } from './app.module';

async function bootstrap() {
  const logger = new Logger('OrderService');
  const app = await NestFactory.create(AppModule);
  const kafkaBroker = process.env.KAFKA_BROKER || 'localhost:9094';

  // Enable CORS for frontend
  app.enableCors({
    origin: ['http://localhost:3000', 'http://localhost:5173'],
    credentials: true,
  });

  app.connectMicroservice<MicroserviceOptions>({
    transport: Transport.KAFKA,
    options: {
      client: {
        clientId: 'order-service',
        brokers: [kafkaBroker],
      },
      consumer: {
        groupId: 'order-service-group',
      },
    },
  });

  await app.startAllMicroservices();

  const port = process.env.ORDER_SERVICE_PORT || 3001;
  await app.listen(port);

  logger.log(`================================================`);
  logger.log(`ORDER SERVICE khởi động thành công`);
  logger.log(`------------------------------------------------`);
  logger.log(`Cổng HTTP: ${port}`);
  logger.log(`Kafka Transport: Nest Microservice`);
  logger.log(`Cơ sở dữ liệu: order_db`);
  logger.log(`Kafka Broker: ${kafkaBroker}`);
  logger.log(`Nhóm consumer: order-service-group`);
  logger.log(`Đăng ký topic: inventory.events, payment.events`);
  logger.log(`================================================`);
}

bootstrap();
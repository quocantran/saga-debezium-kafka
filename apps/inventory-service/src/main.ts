// Inventory Service - Main Entry Point

import { NestFactory } from '@nestjs/core';
import { Logger } from '@nestjs/common';
import { MicroserviceOptions, Transport } from '@nestjs/microservices';
import { AppModule } from './app.module';

async function bootstrap() {
  const logger = new Logger('InventoryService');
  const kafkaBroker = process.env.KAFKA_BROKER || 'localhost:9094';
  const app = await NestFactory.createMicroservice<MicroserviceOptions>(AppModule, {
    transport: Transport.KAFKA,
    options: {
      client: {
        clientId: 'inventory-service',
        brokers: [kafkaBroker],
      },
      consumer: {
        groupId: 'inventory-service-group',
      },
    },
  });

  await app.listen();

  logger.log(`🚀 Inventory Service đã khởi động`);
  logger.log(`📡 Kafka Transport: Nest Microservice`);
  logger.log(`📡 Kafka Broker: ${kafkaBroker}`);
  logger.log(`👥 Nhóm consumer: inventory-service-group`);
  logger.log(`🗄️ Cơ sở dữ liệu: inventory_db`);
}

bootstrap();
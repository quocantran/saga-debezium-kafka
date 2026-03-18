// Order Module

import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { OrderEntity } from './entities/order.entity';
import { OrderService } from './services/order.service';
import { OrderController } from './controllers/order.controller';
import { OrderKafkaConsumer } from './consumers/order.consumer';
import {
  OutboxModule,
  OutboxEntity,
  ProcessedEventEntity,
  IdempotencyService,
  DebeziumConnectorService,
} from '@app/common';

@Module({
  imports: [
    TypeOrmModule.forFeature([
      OrderEntity,
      OutboxEntity,
      ProcessedEventEntity,
    ]),
    OutboxModule,
  ],
  controllers: [OrderController, OrderKafkaConsumer],
  providers: [OrderService, IdempotencyService, DebeziumConnectorService],
})
export class OrderModule {}
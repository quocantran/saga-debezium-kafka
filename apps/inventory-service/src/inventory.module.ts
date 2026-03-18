// Inventory Module

import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { InventoryEntity } from './entities/inventory.entity';
import { InventoryService } from './services/inventory.service';
import { InventoryKafkaConsumer } from './consumers/inventory.consumer';
import {
  OutboxModule,
  OutboxEntity,
  ProcessedEventEntity,
  IdempotencyService,
} from '@app/common';

@Module({
  imports: [
    TypeOrmModule.forFeature([
      InventoryEntity,
      OutboxEntity,
      ProcessedEventEntity,
    ]),
    OutboxModule,
  ],
  controllers: [InventoryKafkaConsumer],
  providers: [InventoryService, IdempotencyService],
})
export class InventoryModule {}
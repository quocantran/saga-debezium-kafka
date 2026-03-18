// Payment Module

import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { PaymentEntity } from './entities/payment.entity';
import { PaymentService } from './services/payment.service';
import { PaymentKafkaConsumer } from './consumers/payment.consumer';
import {
  OutboxModule,
  OutboxEntity,
  ProcessedEventEntity,
  IdempotencyService,
} from '@app/common';

@Module({
  imports: [
    TypeOrmModule.forFeature([
      PaymentEntity,
      OutboxEntity,
      ProcessedEventEntity,
    ]),
    OutboxModule,
  ],
  controllers: [PaymentKafkaConsumer],
  providers: [PaymentService, IdempotencyService],
})
export class PaymentModule {}
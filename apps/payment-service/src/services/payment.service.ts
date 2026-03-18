// Payment Service - Business Logic
// Handles payment processing.

import { Injectable, Logger } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository, DataSource } from 'typeorm';
import { v4 as uuidv4 } from 'uuid';
import { PaymentEntity, PaymentStatus } from '../entities/payment.entity';
import {
  OutboxService,
  AGGREGATE_TYPES,
  EVENT_TYPES,
  InventoryReservedPayload,
} from '@app/common';

@Injectable()
export class PaymentService {
  private readonly logger = new Logger(PaymentService.name);

  constructor(
    @InjectRepository(PaymentEntity)
    private readonly paymentRepository: Repository<PaymentEntity>,
    private readonly outboxService: OutboxService,
    private readonly dataSource: DataSource,
  ) {}

  
  async processPayment(payload: InventoryReservedPayload & { shouldFail?: boolean }): Promise<void> {
    const { orderId, shouldFail, productId, quantity } = payload;
    const amount = 99.99;

    this.logger.debug(`💳 Xử lý thanh toán cho đơn ${orderId} (mô phỏng lỗi: ${shouldFail})`);

    await this.dataSource.transaction(async (manager) => {
      const paymentRepo = manager.getRepository(PaymentEntity);
      const paymentId = uuidv4();

      if (shouldFail) {
        // SIMULATED FAILURE - Demonstration only
        this.logger.warn(
          `❌ Thanh toán thất bại cho đơn ${orderId}: tài khoản hiện không đủ tiền để thanh toán`,
        );

        // Save failed payment record
        const payment = paymentRepo.create({
          id: paymentId,
          orderId,
          amount,
          status: PaymentStatus.FAILED,
          failureReason: 'Tài khoản hiện không đủ tiền để thanh toán',
        });
        await paymentRepo.save(payment);

        // Publish PAYMENT_FAILED event to outbox
        await this.outboxService.createEventInTransaction(manager, {
          aggregateType: AGGREGATE_TYPES.PAYMENT,
          aggregateId: orderId,
          eventType: EVENT_TYPES.PAYMENT_FAILED,
          payload: {
            orderId,
            paymentId,
            productId,
            quantity,
            reason: 'Tài khoản hiện không đủ tiền để thanh toán',
          },
        });

        this.logger.log(`📤 Đã phát sự kiện PAYMENT_FAILED cho đơn ${orderId}`);
      } else {
        // SUCCESS FLOW
        this.logger.log(`✅ Thanh toán thành công cho đơn ${orderId}`);

        // Save successful payment record
        const payment = paymentRepo.create({
          id: paymentId,
          orderId,
          amount,
          status: PaymentStatus.PROCESSED,
        });
        await paymentRepo.save(payment);

        // Publish PAYMENT_PROCESSED event to outbox
        await this.outboxService.createEventInTransaction(manager, {
          aggregateType: AGGREGATE_TYPES.PAYMENT,
          aggregateId: orderId,
          eventType: EVENT_TYPES.PAYMENT_PROCESSED,
          payload: {
            orderId,
            paymentId,
            amount,
          },
        });

        this.logger.log(`📤 Đã phát sự kiện PAYMENT_PROCESSED cho đơn ${orderId}`);
      }
    });
  }

  
  async refundPayment(orderId: string, reason: string): Promise<void> {
    this.logger.log(`🔄 Hoàn tiền cho đơn ${orderId}`);

    const payment = await this.paymentRepository.findOne({
      where: { orderId, status: PaymentStatus.PROCESSED },
    });

    if (!payment) {
      this.logger.warn(`⚠️ Không tìm thấy bản ghi thanh toán thành công cho đơn ${orderId}`);
      return;
    }

    payment.status = PaymentStatus.REFUNDED;
    payment.failureReason = `Đã hoàn tiền: ${reason}`;
    await this.paymentRepository.save(payment);

    this.logger.log(`✅ Đã hoàn tiền giao dịch ${payment.id} cho đơn ${orderId}`);
  }

  
  async findByOrderId(orderId: string): Promise<PaymentEntity | null> {
    return this.paymentRepository.findOne({ where: { orderId } });
  }

  
  async findAll(): Promise<PaymentEntity[]> {
    return this.paymentRepository.find({ order: { createdAt: 'DESC' } });
  }
}
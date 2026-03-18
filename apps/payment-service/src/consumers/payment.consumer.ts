// Payment Kafka Consumer
// Listens to INVENTORY events and processes payments.

import { Controller, Logger } from '@nestjs/common';
import { Ctx, EventPattern, KafkaContext, Payload } from '@nestjs/microservices';
import { PaymentService } from '../services/payment.service';
import {
  KAFKA_TOPICS,
  EVENT_TYPES,
  IdempotencyService,
  InventoryReservedPayload,
} from '@app/common';

@Controller()
export class PaymentKafkaConsumer {
  private readonly logger = new Logger(PaymentKafkaConsumer.name);

  constructor(
    private readonly paymentService: PaymentService,
    private readonly idempotencyService: IdempotencyService,
  ) {}

  @EventPattern(KAFKA_TOPICS.INVENTORY_EVENTS)
  async handleInventoryEvents(@Payload() payload: unknown, @Ctx() context: KafkaContext) {
    await this.handleMessage(payload, context);
  }

  private async handleMessage(rawPayload: unknown, context: KafkaContext) {
    const topic = context.getTopic();
    const message = context.getMessage();

    try {
      const messageBody = this.normalizePayload(rawPayload);
      const headers = Object.fromEntries(
        Object.entries(message.headers || {}).map(([key, value]) => [
          key,
          value == null
            ? undefined
            : Buffer.isBuffer(value)
              ? value.toString()
              : String(value),
        ]),
      ) as Record<string, string | undefined>;

      let eventType: string = headers['eventType'] as string;

      const payload = messageBody.payload || messageBody;
      const eventId = headers['id'];

      if (!eventType) {
        this.logger.warn(
          `Bỏ qua message từ ${topic}: thiếu eventType, headers=${JSON.stringify(headers)}`,
        );
        return;
      }

      if (!eventId) {
        this.logger.warn(
          `Bỏ qua ${eventType} từ ${topic}: thiếu eventId, headers=${JSON.stringify(headers)}`,
        );
        return;
      }

      this.logger.debug(`📨 Nhận sự kiện: ${eventType} từ ${topic}`);

      await this.idempotencyService.processWithIdempotency(
        eventId,
        eventType,
        async () => {
          switch (eventType) {
            case EVENT_TYPES.INVENTORY_RESERVED:
              await this.handleInventoryReserved(
                payload as InventoryReservedPayload & { shouldFail?: boolean },
              );
              break;

            default:
              break;
          }
        },
      );
    } catch (error) {
      this.logger.error(`Lỗi xử lý message: ${error.message}`, error.stack);
    }
  }

  private normalizePayload(rawPayload: unknown): Record<string, any> {
    if (Buffer.isBuffer(rawPayload)) {
      return JSON.parse(rawPayload.toString());
    }
    if (typeof rawPayload === 'string') {
      return JSON.parse(rawPayload);
    }
    if (rawPayload && typeof rawPayload === 'object') {
      return rawPayload as Record<string, any>;
    }
    return {};
  }

  
  private async handleInventoryReserved(payload: InventoryReservedPayload & { shouldFail?: boolean }) {
    this.logger.debug(`💳 Bắt đầu xử lý thanh toán cho đơn ${payload.orderId}`);
    await this.paymentService.processPayment(payload);
  }
}
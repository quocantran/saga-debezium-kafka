// Order Kafka Consumer

import { Controller, Logger } from '@nestjs/common';
import { Ctx, EventPattern, KafkaContext, Payload } from '@nestjs/microservices';
import { OrderService } from '../services/order.service';
import {
  KAFKA_TOPICS,
  EVENT_TYPES,
  IdempotencyService,
  InventoryReservedPayload,
  InventoryReserveFailedPayload,
  InventoryCompensatedPayload,
  PaymentProcessedPayload,
  PaymentFailedPayload,
} from '@app/common';

@Controller()
export class OrderKafkaConsumer {
  private readonly logger = new Logger(OrderKafkaConsumer.name);

  constructor(
    private readonly orderService: OrderService,
    private readonly idempotencyService: IdempotencyService,
  ) {}

  @EventPattern(KAFKA_TOPICS.INVENTORY_EVENTS)
  async handleInventoryEvents(@Payload() payload: unknown, @Ctx() context: KafkaContext) {
    await this.handleMessage(payload, context);
  }

  @EventPattern(KAFKA_TOPICS.PAYMENT_EVENTS)
  async handlePaymentEvents(@Payload() payload: unknown, @Ctx() context: KafkaContext) {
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

      // Outbox Event Router puts eventType in headers, not body
      let eventType: string = headers['eventType'] as string;

      // With Outbox Event Router + expand.json.payload=true,
      // the message body IS the payload (already expanded)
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
              await this.handleInventoryReserved(payload as InventoryReservedPayload);
              break;

            case EVENT_TYPES.PAYMENT_PROCESSED:
              await this.handlePaymentProcessed(payload as PaymentProcessedPayload);
              break;

            case EVENT_TYPES.PAYMENT_FAILED:
              await this.handlePaymentFailed(payload as PaymentFailedPayload);
              break;

            case EVENT_TYPES.INVENTORY_COMPENSATED:
              await this.handleInventoryCompensated(payload as InventoryCompensatedPayload);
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

  
  private async handleInventoryReserved(payload: InventoryReservedPayload) {
    await this.orderService.markInventoryReserved(payload.orderId);
  }

  
  private async handlePaymentProcessed(payload: PaymentProcessedPayload) {
    this.logger.log(`💳 Thanh toán thành công cho đơn ${payload.orderId}`);
    await this.orderService.completeOrder(payload.orderId);
  }

  
  private async handlePaymentFailed(payload: PaymentFailedPayload) {
    this.logger.log(`❌ Thanh toán thất bại cho đơn ${payload.orderId}: ${payload.reason}`);
    // Don't cancel yet - wait for inventory compensation
    // The saga will be cancelled after INVENTORY_COMPENSATED
  }

  
  private async handleInventoryCompensated(payload: InventoryCompensatedPayload) {
    this.logger.log(`🔄 Kho đã hoàn tồn cho đơn ${payload.orderId}`);
    await this.orderService.cancelOrder(payload.orderId, payload.reason);
  }
}
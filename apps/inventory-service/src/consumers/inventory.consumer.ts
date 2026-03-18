// Inventory Kafka Consumer

import { Controller, Logger } from '@nestjs/common';
import { Ctx, EventPattern, KafkaContext, Payload } from '@nestjs/microservices';
import { InventoryService } from '../services/inventory.service';
import {
  KAFKA_TOPICS,
  EVENT_TYPES,
  IdempotencyService,
  OrderCreatedPayload,
  PaymentFailedPayload,
  OrderCompletedPayload,
} from '@app/common';

@Controller()
export class InventoryKafkaConsumer {
  private readonly logger = new Logger(InventoryKafkaConsumer.name);

  constructor(
    private readonly inventoryService: InventoryService,
    private readonly idempotencyService: IdempotencyService,
  ) {}

  @EventPattern(KAFKA_TOPICS.ORDER_EVENTS)
  async handleOrderEvents(@Payload() payload: unknown, @Ctx() context: KafkaContext) {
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

      const processEvent = async () => {
        switch (eventType) {
          case EVENT_TYPES.ORDER_CREATED:
            await this.handleOrderCreated(payload as OrderCreatedPayload);
            break;

          case EVENT_TYPES.PAYMENT_FAILED:
            await this.handlePaymentFailed(payload as PaymentFailedPayload);
            break;

          case EVENT_TYPES.ORDER_COMPLETED:
            await this.handleOrderCompleted(payload as OrderCompletedPayload);
            break;

          default:
            break;
        }
      };

      const isOrderCreatedRaceDemo =
        eventType === EVENT_TYPES.ORDER_CREATED &&
        Boolean((payload as OrderCreatedPayload).idempotencyRaceDemo);

      if (isOrderCreatedRaceDemo) {
        // Artificial race condition for idempotency demo:
        // same eventId processed concurrently 2 times.
        await Promise.all([
          this.idempotencyService.processWithIdempotency(eventId, eventType, processEvent),
          this.idempotencyService.processWithIdempotency(eventId, eventType, processEvent),
        ]);
        return;
      }

      await this.idempotencyService.processWithIdempotency(eventId, eventType, processEvent);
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

  
  private async handleOrderCreated(payload: OrderCreatedPayload) {
    await this.inventoryService.reserveInventory(payload);
  }

  
  private async handlePaymentFailed(payload: PaymentFailedPayload) {
    if (!payload.productId || !payload.quantity) {
      this.logger.warn(
        `⚠️ PAYMENT_FAILED thiếu productId/quantity cho đơn ${payload.orderId}, không thể hoàn kho tự động`,
      );
      return;
    }

    await this.inventoryService.compensateInventory(
      payload.orderId,
      payload.productId,
      payload.quantity,
      payload.reason,
    );
  }

  
  private async handleOrderCompleted(payload: OrderCompletedPayload) {
    await this.inventoryService.confirmReservation(payload.orderId, payload.productId);
  }
}
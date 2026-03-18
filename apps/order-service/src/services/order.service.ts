import { Injectable, Logger } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository, DataSource } from 'typeorm';
import { v4 as uuidv4 } from 'uuid';
import { OrderEntity, OrderStatus } from '../entities/order.entity';
import {
  OutboxService,
  AGGREGATE_TYPES,
  EVENT_TYPES,
  OrderCreatedPayload,
} from '@app/common';

export interface CreateOrderDto {
  productId: string;
  quantity: number;
  totalAmount: number;
}

@Injectable()
export class OrderService {
  private readonly logger = new Logger(OrderService.name);

  constructor(
    @InjectRepository(OrderEntity)
    private readonly orderRepository: Repository<OrderEntity>,
    private readonly outboxService: OutboxService,
    private readonly dataSource: DataSource,
  ) {}

  
  async createOrder(dto: CreateOrderDto): Promise<OrderEntity> {
    const order = await this.createOrderInternal(dto, false, false);
    this.logger.log(`✅ Đơn hàng ${order.id} được tạo thành công`);
    return order;
  }

  
  async createOrderForIdempotencyDemo(dto: CreateOrderDto): Promise<OrderEntity> {
    const order = await this.createOrderInternal(dto, false, true);
    this.logger.log(`✅ Đơn hàng ${order.id} (demo idempotency race) được tạo thành công`);
    return order;
  }

  
  async createOrderWithFailure(dto: CreateOrderDto): Promise<OrderEntity> {
    return this.createOrderInternal(dto, true, false);
  }

  
  private async createOrderInternal(
    dto: CreateOrderDto,
    shouldFail: boolean,
    idempotencyRaceDemo: boolean,
  ): Promise<OrderEntity> {
    const orderId = uuidv4();

    this.logger.debug(`📝 Tạo đơn hàng ${orderId} (mô phỏng lỗi thanh toán: ${shouldFail})`);

    // Run in transaction to ensure atomicity
    const order = await this.dataSource.transaction(async (manager) => {
      // 1. Save order
      const orderRepo = manager.getRepository(OrderEntity);
      const order = orderRepo.create({
        id: orderId,
        productId: dto.productId,
        quantity: dto.quantity,
        totalAmount: dto.totalAmount,
        status: OrderStatus.PENDING,
        shouldFail,
      });
      await orderRepo.save(order);

      // 2. Write to outbox (in same transaction!)
      const payload: OrderCreatedPayload = {
        orderId: order.id,
        productId: order.productId,
        quantity: order.quantity,
        totalAmount: order.totalAmount,
        shouldFail,
        idempotencyRaceDemo,
      };

      await this.outboxService.createEventInTransaction(manager, {
        aggregateType: AGGREGATE_TYPES.ORDER,
        aggregateId: order.id,
        eventType: EVENT_TYPES.ORDER_CREATED,
        payload,
      });

      return order;
    });

    return order;
  }

  
  async completeOrder(orderId: string): Promise<void> {
    this.logger.log(`📝 Hoàn tất đơn hàng ${orderId}`);

    await this.dataSource.transaction(async (manager) => {
      const orderRepo = manager.getRepository(OrderEntity);
      const order = await orderRepo.findOne({ where: { id: orderId } });

      if (!order) {
        this.logger.warn(`⚠️ Không tìm thấy đơn hàng ${orderId} để hoàn tất`);
        return;
      }

      // Update order status
      await orderRepo.update(orderId, { status: OrderStatus.COMPLETED });

      // Write completion event to outbox
      await this.outboxService.createEventInTransaction(manager, {
        aggregateType: AGGREGATE_TYPES.ORDER,
        aggregateId: orderId,
        eventType: EVENT_TYPES.ORDER_COMPLETED,
        payload: {
          orderId,
          productId: order.productId,
          quantity: order.quantity,
          status: 'COMPLETED',
        },
      });
    });

    this.logger.log(`✅ Đơn hàng ${orderId} đã hoàn tất`);
  }

  
  async cancelOrder(orderId: string, reason: string): Promise<void> {
    this.logger.log(`📝 Hủy đơn hàng ${orderId}: ${reason}`);

    await this.orderRepository.update(orderId, { status: OrderStatus.CANCELLED });

    this.logger.log(`✅ Đơn hàng ${orderId} đã hủy`);
  }

  
  async markInventoryReserved(orderId: string): Promise<void> {
    await this.orderRepository.update(orderId, {
      status: OrderStatus.INVENTORY_RESERVED,
    });
  }

  
  async findById(id: string): Promise<OrderEntity | null> {
    return this.orderRepository.findOne({ where: { id } });
  }

  
  async findAll(): Promise<OrderEntity[]> {
    return this.orderRepository.find({ order: { createdAt: 'DESC' } });
  }
}
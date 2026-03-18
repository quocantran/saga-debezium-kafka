// Inventory Service - Business Logic
// Handles inventory reservation and compensation.

import { Injectable, Logger } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository, DataSource } from 'typeorm';
import { InventoryEntity } from '../entities/inventory.entity';
import {
  OutboxService,
  AGGREGATE_TYPES,
  EVENT_TYPES,
  OrderCreatedPayload,
} from '@app/common';

@Injectable()
export class InventoryService {
  private readonly logger = new Logger(InventoryService.name);

  constructor(
    @InjectRepository(InventoryEntity)
    private readonly inventoryRepository: Repository<InventoryEntity>,
    private readonly outboxService: OutboxService,
    private readonly dataSource: DataSource,
  ) {}

  
  async reserveInventory(payload: OrderCreatedPayload): Promise<void> {
    const { orderId, productId, quantity, shouldFail } = payload;
    this.logger.debug(
      `📦 Bắt đầu trừ tồn kho cho đơn ${orderId}: sản phẩm=${productId}, số lượng=${quantity}`,
    );

    await this.dataSource.transaction(async (manager) => {
      const inventoryRepo = manager.getRepository(InventoryEntity);

      // 1. Get inventory item
      const inventory = await inventoryRepo.findOne({
        where: { productId },
        lock: { mode: 'pessimistic_write' }, // Lock for concurrent access
      });

      if (!inventory) {
        // Inventory not found - publish failure event
        this.logger.warn(`❌ Không tìm thấy sản phẩm ${productId} trong kho`);
        await this.publishReservationFailed(
          manager,
          orderId,
          productId,
          quantity,
          'Không tìm thấy sản phẩm trong kho',
        );
        return;
      }

      const beforeStock = inventory.quantity;
      if (beforeStock < quantity) {
        // Not enough stock - publish failure event
        this.logger.warn(
          `❌ Tồn kho không đủ cho ${productId}: hiện tại=${beforeStock}, yêu cầu=${quantity}`,
        );
        await this.publishReservationFailed(
          manager,
          orderId,
          productId,
          quantity,
          `Tồn kho không đủ: còn ${beforeStock}`,
        );
        return;
      }

      // 2. Trừ trực tiếp tồn kho
      inventory.quantity -= quantity;
      await inventoryRepo.save(inventory);
      const afterStock = inventory.quantity;

      // 3. Publish INVENTORY_RESERVED event to outbox
      await this.outboxService.createEventInTransaction(manager, {
        aggregateType: AGGREGATE_TYPES.INVENTORY,
        aggregateId: orderId, // Use orderId as aggregate ID for saga tracking
        eventType: EVENT_TYPES.INVENTORY_RESERVED,
        payload: {
          orderId,
          productId,
          quantity,
          shouldFail, // Pass through for payment service
        },
      });

      this.logger.log(
        `✅ Đã trừ kho cho đơn ${orderId}: sản phẩm=${productId}, trước=${beforeStock}, sau=${afterStock}`,
      );
    });
  }

  
  async compensateInventory(
    orderId: string,
    productId: string,
    quantity: number,
    reason: string,
  ): Promise<void> {
    this.logger.debug(
      `🔄 Bắt đầu hoàn kho cho đơn ${orderId}: sản phẩm=${productId}, số lượng=${quantity}, lý do=${reason}`,
    );

    await this.dataSource.transaction(async (manager) => {
      const inventoryRepo = manager.getRepository(InventoryEntity);

      // 1. Cộng lại tồn kho đã trừ
      const inventory = await inventoryRepo.findOne({
        where: { productId },
        lock: { mode: 'pessimistic_write' },
      });

      if (!inventory) {
        this.logger.warn(
          `⚠️ Không tìm thấy sản phẩm ${productId} để hoàn kho cho đơn ${orderId}`,
        );
        return;
      }

      const beforeStock = inventory.quantity;
      inventory.quantity += quantity;
      await inventoryRepo.save(inventory);
      const afterStock = inventory.quantity;

      // 2. Publish INVENTORY_COMPENSATED event to outbox
      await this.outboxService.createEventInTransaction(manager, {
        aggregateType: AGGREGATE_TYPES.INVENTORY,
        aggregateId: orderId,
        eventType: EVENT_TYPES.INVENTORY_COMPENSATED,
        payload: {
          orderId,
          productId,
          quantity,
          reason,
        },
      });

      this.logger.log(
        `✅ Đã hoàn kho cho đơn ${orderId}: sản phẩm=${productId}, trước=${beforeStock}, sau=${afterStock}`,
      );
      this.logger.log(
        `📊 Tồn kho cuối cùng sau FAIL (đã compensate): sản phẩm=${productId}, tồn=${afterStock}`,
      );
    });
  }

  
  async confirmReservation(orderId: string, productId: string): Promise<void> {
    this.logger.log(`✅ Xác nhận saga SUCCESS cho đơn ${orderId}`);

    const inventory = await this.inventoryRepository.findOne({
      where: { productId },
    });

    if (!inventory) {
      this.logger.warn(
        `⚠️ Không tìm thấy sản phẩm ${productId} khi xác nhận đơn thành công ${orderId}`,
      );
      return;
    }

    this.logger.log(
      `📊 Tồn kho cuối cùng sau SUCCESS: sản phẩm=${productId}, tồn=${inventory.quantity}`,
    );
  }

  
  private async publishReservationFailed(
    manager: any,
    orderId: string,
    productId: string,
    quantity: number,
    reason: string,
  ): Promise<void> {
    await this.outboxService.createEventInTransaction(manager, {
      aggregateType: AGGREGATE_TYPES.INVENTORY,
      aggregateId: orderId,
      eventType: EVENT_TYPES.INVENTORY_RESERVE_FAILED,
      payload: {
        orderId,
        productId,
        quantity,
        reason,
      },
    });
  }

  
  async findAll(): Promise<InventoryEntity[]> {
    return this.inventoryRepository.find();
  }

  
  async findByProductId(productId: string): Promise<InventoryEntity | null> {
    return this.inventoryRepository.findOne({ where: { productId } });
  }
}
// Outbox Entity - Core of Outbox Pattern
// This entity stores events that need to be published.

import {
  Entity,
  PrimaryColumn,
  Column,
  CreateDateColumn,
  Index,
} from 'typeorm';

@Entity('outbox')
@Index(['aggregateType', 'aggregateId'])
@Index(['eventType'])
@Index(['processed'])
export class OutboxEntity {
  @PrimaryColumn({ type: 'varchar', length: 36 })
  id: string;

  @Column({ name: 'aggregate_type', type: 'varchar', length: 255 })
  aggregateType: string; // 'order', 'inventory', 'payment'

  @Column({ name: 'aggregate_id', type: 'varchar', length: 36 })
  aggregateId: string; // The ID of the business entity (orderId, etc.)

  @Column({ name: 'event_type', type: 'varchar', length: 255 })
  eventType: string; // 'ORDER_CREATED', 'INVENTORY_RESERVED', etc.

  @Column({ type: 'json' })
  payload: Record<string, any>; // Event data

  @CreateDateColumn({ name: 'created_at', type: 'timestamp', precision: 6 })
  createdAt: Date;

  @Column({ type: 'boolean', default: false })
  processed: boolean;
}
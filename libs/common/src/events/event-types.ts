// Event Types - Saga Event Definitions

// Aggregate types (used for Debezium routing)
export const AGGREGATE_TYPES = {
  ORDER: 'order',
  INVENTORY: 'inventory',
  PAYMENT: 'payment',
} as const;

// Event types
export const EVENT_TYPES = {
  // Order events
  ORDER_CREATED: 'ORDER_CREATED',
  ORDER_COMPLETED: 'ORDER_COMPLETED',

  // Inventory events
  INVENTORY_RESERVED: 'INVENTORY_RESERVED',
  INVENTORY_RESERVE_FAILED: 'INVENTORY_RESERVE_FAILED',
  INVENTORY_COMPENSATED: 'INVENTORY_COMPENSATED',

  // Payment events
  PAYMENT_PROCESSED: 'PAYMENT_PROCESSED',
  PAYMENT_FAILED: 'PAYMENT_FAILED',
} as const;

export const KAFKA_TOPICS = {
  ORDER_EVENTS: 'order.events',
  INVENTORY_EVENTS: 'inventory.events',
  PAYMENT_EVENTS: 'payment.events',
} as const;

// Event Payloads

export interface OrderCreatedPayload {
  orderId: string;
  productId: string;
  quantity: number;
  totalAmount: number;
  shouldFail: boolean;
  idempotencyRaceDemo?: boolean;
}

export interface InventoryReservedPayload {
  orderId: string;
  productId: string;
  quantity: number;
}

export interface InventoryReserveFailedPayload {
  orderId: string;
  productId: string;
  quantity: number;
  reason: string;
}

export interface InventoryCompensatedPayload {
  orderId: string;
  productId: string;
  quantity: number;
  reason: string;
}

export interface PaymentProcessedPayload {
  orderId: string;
  paymentId: string;
  amount: number;
}

export interface PaymentFailedPayload {
  orderId: string;
  productId: string;
  quantity: number;
  reason: string;
}

export interface OrderCompletedPayload {
  orderId: string;
  productId: string;
  quantity: number;
  status: 'COMPLETED';
}

// Type helper for Debezium event format
export interface DebeziumOutboxEvent {
  id: string;
  eventType: string;
  aggregateId: string;
  aggregateType: string;
  payload: any;
  timestamp?: string;
}
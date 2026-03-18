# Demo Saga Pattern - Demo Giao Dịch Phân Tán

Dự án demo luồng **Saga Pattern (Choreography)** kết hợp **Outbox Pattern** và **CDC với Debezium** để xử lý giao dịch phân tán giữa các microservice.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────────────┐
│                                    FRONTEND                                          │
│                              React + Vite (Port 3000)                               │
│                    [Order Success Button] [Order Fail Button]                        │
└─────────────────────────────────────────────────────────────────────────────────────┘
                                         │
                                         ▼
┌─────────────────────────────────────────────────────────────────────────────────────┐
│                              API GATEWAY / ORDER SERVICE                             │
│                                  NestJS (Port 3001)                                  │
│                          POST /orders/success, /orders/fail                          │
└─────────────────────────────────────────────────────────────────────────────────────┘
                                         │
         ┌───────────────────────────────┼───────────────────────────────┐
         │                               │                               │
         ▼                               ▼                               ▼
┌─────────────────┐           ┌─────────────────┐           ┌─────────────────┐
│  ORDER SERVICE  │           │INVENTORY SERVICE│           │ PAYMENT SERVICE │
│   (Port 3001)   │           │ (Kafka Worker)  │           │ (Kafka Worker)  │
├─────────────────┤           ├─────────────────┤           ├─────────────────┤
│   [order_db]    │           │ [inventory_db]  │           │  [payment_db]   │
│ ┌─────────────┐ │           │ ┌─────────────┐ │           │ ┌─────────────┐ │
│ │   orders    │ │           │ │ inventory   │ │           │ │  payments   │ │
│ └─────────────┘ │           │ └─────────────┘ │           │ └─────────────┘ │
│ ┌─────────────┐ │           │ └─────────────┘ │           │ ┌─────────────┐ │
│ │   outbox    │ │           │ ┌─────────────┐ │           │ │   outbox    │ │
│ └─────────────┘ │           │ │   outbox    │ │           │ └─────────────┘ │
│       │         │           │ └─────────────┘ │           │       │         │
│       │ CDC     │           │       │ CDC     │           │       │ CDC     │
└───────│─────────┘           └───────│─────────┘           └───────│─────────┘
        │                             │                             │
        │ order-outbox-connector      │ inventory-outbox-connector  │ payment-outbox-connector
        └─────────────────────────────┼─────────────────────────────┘
                                      │
                                      ▼
                        ┌───────────────────────┐
                        │      DEBEZIUM         │
                        │ (3 CDC Connectors)    │
                        │     Port: 8083        │
                        └───────────────────────┘
                                      │
                                      ▼
                        ┌───────────────────────┐
                        │        KAFKA          │
                        │   (Message Broker)    │
                        │ Port: 9092 (internal) │
                        │ Port: 9094 (external) │
                        ├───────────────────────┤
                        │ Topics:               │
                        │ • order.events        │
                        │ • inventory.events    │
                        │ • payment.events      │
                        └───────────────────────┘
                                      │
                                      │ Subscribe
         ┌────────────────────────────┼────────────────────────────┐
         │                            │                            │
         ▼                            ▼                            ▼
   ORDER SERVICE              INVENTORY SERVICE            PAYMENT SERVICE
   (Kafka Consumer)           (Kafka Consumer)            (Kafka Consumer)
```

## Mỗi Service Một Database

Mỗi service có database riêng, đúng với nguyên tắc cốt lõi của kiến trúc microservice:

| Service | Database | Tables |
|---------|----------|--------|
| Order Service | `order_db` | orders, outbox, processed_events |
| Inventory Service | `inventory_db` | inventory, outbox, processed_events |
| Payment Service | `payment_db` | payments, outbox, processed_events |

**Vì sao tách database?**
- **Giảm phụ thuộc**: Service không truy cập trực tiếp dữ liệu của nhau.
- **Scale độc lập**: Mỗi service có thể scale database theo nhu cầu riêng.
- **Tự do công nghệ**: Mỗi service có thể dùng DB engine khác nhau.
- **Cô lập sự cố**: Lỗi ở một DB không làm sập toàn bộ hệ thống.

---

## Why These Patterns?

### 1. Saga Pattern (Choreography)

**Problem:** In microservices, you can't use traditional ACID transactions across services.

**Solution:** Saga breaks a distributed transaction into a sequence of local transactions. Each service:
- Completes its local transaction
- Publishes an event
- Other services react to events

**Choreography vs Orchestration:**
- **Choreography** (used here): Services coordinate themselves by listening to events. No central controller.
- **Orchestration**: A central orchestrator tells services what to do.

**Why Choreography for this demo?**
- Simpler to understand
- Loosely coupled
- Shows clear event flow

### 2. Outbox Pattern

**Problem:** Dual-write problem - You need to:
1. Save data to database
2. Publish event to Kafka

If step 1 succeeds but step 2 fails, you have inconsistency.

**Solution:** Write business data AND event to the SAME database in ONE transaction.
- Business data → `orders` table
- Event → `outbox` table
- Both in single transaction = guaranteed consistency

### 3. CDC with Debezium

**Problem:** How to get events from outbox table to Kafka reliably?

**Solution:** Debezium captures changes from database transaction logs and publishes to Kafka.
- No code needed to publish events
- Guaranteed delivery
- No polling overhead

---

## Luồng Saga

### Luồng SUCCESS

```
┌──────────┐    ┌───────────┐    ┌─────────────┐    ┌───────────────┐    ┌───────────────┐
│ API Call │───►│  ORDER    │───►│  INVENTORY  │───►│    PAYMENT    │───►│    ORDER      │
│ /success │    │  CREATED  │    │  RESERVED   │    │   PROCESSED   │    │  COMPLETED    │
└──────────┘    └───────────┘    └─────────────┘    └───────────────┘    └───────────────┘
                     │                  │                   │                    │
                     │                  │                   │                    │
              Order Service      Inventory Service   Payment Service      Order Service
              saves order        reserves stock      processes payment   updates status
              + outbox event     + outbox event      + outbox event      to COMPLETED
```

Các bước xử lý:
1. Người dùng gọi `POST /orders/success`.
2. Order Service tạo đơn (`PENDING`) và ghi sự kiện `ORDER_CREATED` vào outbox.
3. Debezium đọc outbox và đẩy sự kiện lên topic `order.events`.
4. Inventory Service nhận `ORDER_CREATED`, trừ tồn kho ngay, rồi ghi `INVENTORY_RESERVED` vào outbox.
5. Debezium đẩy sang topic `inventory.events`.
6. Payment Service nhận `INVENTORY_RESERVED`, thanh toán thành công, ghi `PAYMENT_PROCESSED` vào outbox.
7. Debezium đẩy sang topic `payment.events`.
8. Order Service nhận `PAYMENT_PROCESSED`, cập nhật đơn `COMPLETED`, ghi `ORDER_COMPLETED`.
9. Inventory Service nhận `ORDER_COMPLETED` và log tồn kho cuối cùng để xác nhận không cần compensate.

### Luồng FAIL (Compensation)

```
┌──────────┐    ┌───────────┐    ┌─────────────┐    ┌───────────────┐
│ API Call │───►│  ORDER    │───►│  INVENTORY  │───►│   PAYMENT     │
│ /fail    │    │  CREATED  │    │  RESERVED   │    │   FAILED      │
└──────────┘    └───────────┘    └─────────────┘    └───────┬───────┘
                                                           │
                     ┌─────────────────────────────────────┘
                     │
                     ▼
              ┌─────────────┐    ┌───────────────┐
              │  INVENTORY  │───►│    ORDER      │
              │ COMPENSATED │    │  CANCELLED    │
              └─────────────┘    └───────────────┘
```

Các bước xử lý:
1. Người dùng gọi `POST /orders/fail`.
2. Order Service tạo đơn với `shouldFail: true`, ghi `ORDER_CREATED` vào outbox.
3. Inventory Service nhận sự kiện, trừ tồn kho trước để giữ nhất quán luồng nghiệp vụ.
4. Payment Service mô phỏng lỗi và phát `PAYMENT_FAILED` với lý do: **"Tài khoản hiện không đủ tiền để thanh toán"**.
5. Inventory Service nhận `PAYMENT_FAILED`, cộng tồn kho lại (compensate), phát `INVENTORY_COMPENSATED`.
6. Order Service nhận `INVENTORY_COMPENSATED`, cập nhật đơn `CANCELLED` và phát `ORDER_CANCELLED`.
7. Inventory Service log tồn kho cuối cùng sau compensate để xác nhận kho đã quay về trạng thái đúng.

---

## Database Schema

### Order Service Database (`order_db`)
```sql
-- Orders table
CREATE TABLE orders (
    id VARCHAR(36) PRIMARY KEY,
    product_id VARCHAR(36) NOT NULL,
    quantity INT NOT NULL,
    total_amount DECIMAL(10,2) NOT NULL,
    status ENUM('PENDING', 'INVENTORY_RESERVED', 'PAYMENT_PROCESSED', 'COMPLETED', 'CANCELLED') DEFAULT 'PENDING',
    should_fail BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- Outbox table (for CDC)
CREATE TABLE outbox (
    id VARCHAR(36) PRIMARY KEY,
    aggregate_type VARCHAR(255) NOT NULL,
    aggregate_id VARCHAR(36) NOT NULL,
    event_type VARCHAR(255) NOT NULL,
    payload JSON NOT NULL,
    created_at TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP(6),
    processed BOOLEAN DEFAULT FALSE
);
```

### Inventory Service Database (`inventory_db`)
```sql
CREATE TABLE inventory (
    id VARCHAR(36) PRIMARY KEY,
    product_id VARCHAR(36) NOT NULL UNIQUE,
    product_name VARCHAR(255) NOT NULL,
  quantity INT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- Outbox table (for CDC)
CREATE TABLE outbox ( ... same structure ... );
```

### Payment Service Database (`payment_db`)
```sql
CREATE TABLE payments (
    id VARCHAR(36) PRIMARY KEY,
    order_id VARCHAR(36) NOT NULL,
    amount DECIMAL(10,2) NOT NULL,
    status ENUM('PENDING', 'PROCESSED', 'FAILED', 'REFUNDED') DEFAULT 'PENDING',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- Outbox table (for CDC)
CREATE TABLE outbox ( ... same structure ... );
```

---

## Event Definitions

### ORDER_CREATED
```json
{
  "eventType": "ORDER_CREATED",
  "aggregateId": "order-123",
  "payload": {
    "orderId": "order-123",
    "productId": "product-456",
    "quantity": 2,
    "totalAmount": 99.99,
    "shouldFail": false
  },
  "timestamp": "2024-01-15T10:30:00Z"
}
```

### INVENTORY_RESERVED
```json
{
  "eventType": "INVENTORY_RESERVED",
  "aggregateId": "order-123",
  "payload": {
    "orderId": "order-123",
    "productId": "product-456",
    "quantity": 2
  },
  "timestamp": "2024-01-15T10:30:01Z"
}
```

### PAYMENT_PROCESSED
```json
{
  "eventType": "PAYMENT_PROCESSED",
  "aggregateId": "order-123",
  "payload": {
    "orderId": "order-123",
    "paymentId": "pay-101",
    "amount": 99.99
  },
  "timestamp": "2024-01-15T10:30:02Z"
}
```

### PAYMENT_FAILED
```json
{
  "eventType": "PAYMENT_FAILED",
  "aggregateId": "order-123",
  "payload": {
    "orderId": "order-123",
    "productId": "product-456",
    "quantity": 2,
    "reason": "Tài khoản hiện không đủ tiền để thanh toán"
  },
  "timestamp": "2024-01-15T10:30:02Z"
}
```

### INVENTORY_COMPENSATED
```json
{
  "eventType": "INVENTORY_COMPENSATED",
  "aggregateId": "order-123",
  "payload": {
    "orderId": "order-123",
    "productId": "product-456",
    "quantity": 2,
    "reason": "Tài khoản hiện không đủ tiền để thanh toán"
  },
  "timestamp": "2024-01-15T10:30:03Z"
}
```

### ORDER_COMPLETED / ORDER_CANCELLED
```json
{
  "eventType": "ORDER_COMPLETED",
  "aggregateId": "order-123",
  "payload": {
    "orderId": "order-123",
    "productId": "product-456",
    "quantity": 2,
    "status": "COMPLETED"
  },
  "timestamp": "2024-01-15T10:30:03Z"
}
```

---

## Kafka Topics

| Topic | Publisher | Subscribers | Events |
|-------|-----------|-------------|--------|
| `order.events` | Order Service | Inventory Service | ORDER_CREATED, ORDER_COMPLETED, ORDER_CANCELLED |
| `inventory.events` | Inventory Service | Payment Service, Order Service | INVENTORY_RESERVED, INVENTORY_COMPENSATED |
| `payment.events` | Payment Service | Order Service, Inventory Service | PAYMENT_PROCESSED, PAYMENT_FAILED |

---

## API Endpoints

### Order Service (Port 3001)

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/orders/success` | Tạo đơn theo luồng thành công |
| POST | `/orders/fail` | Tạo đơn theo luồng thất bại để chạy compensate |

### Request Body
```json
{
  "productId": "product-456",
  "quantity": 2,
  "totalAmount": 99.99
}
```

---

## Quick Start

#### 1. Start Backend (auto setup)
```bash
cd backend
npm install
npm run start:all
```

`npm run start:all` sẽ tự động:
1. Chạy `docker compose -f ../docker-compose.yml up -d` để bật MySQL, Kafka, Debezium.
2. Khi Order Service khởi động, service `DebeziumConnectorService` sẽ:
   - kiểm tra Debezium connector list,
   - nếu chưa có connector nào thì tự tạo `outbox-connector`,
   - nếu đã có connector thì dừng, không tạo mới.
3. Khởi động đồng thời 3 service backend với màu log riêng.

#### 2. Start Frontend
```bash
cd frontend
npm install
npm run dev
```

#### 3. Open Browser
- Frontend: http://localhost:3000
- Order Service: http://localhost:3001
- Kafka UI: http://localhost:8099
- Debezium: http://localhost:8083

---

## Project Structure

```
demo-saga/
├── docker-compose.yml          # Infrastructure (Kafka, MySQL, Debezium)
├── README.md                   # This file
├── scripts/
│   ├── register-connectors.sh  # Deprecated (khong can dung nua)
│   ├── init-db.sql            # Database initialization
│   └── create-topics.sh       # Create Kafka topics
├── backend/
│   ├── package.json
│   ├── nest-cli.json
│   ├── libs/
│   │   └── common/            # Shared code
│   │       ├── src/
│   │       │   ├── outbox/    # Outbox pattern implementation
│   │       │   ├── events/    # Event definitions
│   │       │   └── kafka/     # Kafka utilities
│   └── apps/
│       ├── order-service/     # Order Service (Port 3001)
│       ├── inventory-service/ # Inventory Service (Kafka Microservice)
│       └── payment-service/   # Payment Service (Kafka Microservice)
└── frontend/
    ├── package.json
    ├── vite.config.ts
    └── src/
        ├── App.tsx
        └── components/
            ├── OrderButtons.tsx
            └── EventTimeline.tsx
```

---

## Debugging Tips

### View Kafka Messages
```bash
# In Kafka container
docker exec -it kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order.events \
  --from-beginning
```

### Check Debezium Connector Status
```bash
curl http://localhost:8083/connectors/order-outbox-connector/status | jq
```

### View Outbox Table
```sql
SELECT * FROM outbox ORDER BY created_at DESC LIMIT 10;
```

### Check Service Logs
```bash
# In separate terminals
npm run start:order
npm run start:inventory
npm run start:payment
```

---

## Idempotency

Each service checks if an event was already processed using the `event_id`:

```typescript
// Before processing
const existing = await this.processedEventsRepo.findOne({ eventId });
if (existing) {
  this.logger.log(`Event ${eventId} already processed, skipping`);
  return;
}

// After processing
await this.processedEventsRepo.save({ eventId, processedAt: new Date() });
```

---

## License

MIT - For educational purposes only.

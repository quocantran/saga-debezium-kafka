// Order Controller - REST API

import {
  Controller,
  Post,
  Body,
  Logger,
} from '@nestjs/common';
import { OrderService, CreateOrderDto } from '../services/order.service';
import { OrderEntity } from '../entities/order.entity';

@Controller()
export class OrderController {
  private readonly logger = new Logger(OrderController.name);

  constructor(private readonly orderService: OrderService) {}

  
  @Post('orders/success')
  async createSuccessOrder(@Body() dto?: CreateOrderDto): Promise<OrderEntity> {
    this.logger.log('-------------- Bắt đầu tạo đơn hàng thành công --------------');

    // Use default values if no body provided
    const orderDto: CreateOrderDto = {
      productId: dto?.productId || 'PROD-001',
      quantity: dto?.quantity || 1,
      totalAmount: dto?.totalAmount || 99.99,
    };

    return this.orderService.createOrder(orderDto);
  }

  
  @Post('orders/fail')
  async createFailOrder(@Body() dto?: CreateOrderDto): Promise<OrderEntity> {
    this.logger.log('-------------- Bắt đầu tạo đơn hàng thất bại --------------');

    // Use default values if no body provided
    const orderDto: CreateOrderDto = {
      productId: dto?.productId || 'PROD-001',
      quantity: dto?.quantity || 1,
      totalAmount: dto?.totalAmount || 99.99,
    };

    return this.orderService.createOrderWithFailure(orderDto);
  }

  
  @Post('orders/success-idempotency')
  async createSuccessOrderIdempotencyDemo(@Body() dto?: CreateOrderDto): Promise<OrderEntity> {
    this.logger.log('-------------- Bắt đầu tạo đơn hàng success (demo idempotency) --------------');

    const orderDto: CreateOrderDto = {
      productId: dto?.productId || 'PROD-001',
      quantity: dto?.quantity || 1,
      totalAmount: dto?.totalAmount || 99.99,
    };

    return this.orderService.createOrderForIdempotencyDemo(orderDto);
  }
}
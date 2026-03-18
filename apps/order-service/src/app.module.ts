// Order Service - App Module

import { Module } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { TypeOrmModule } from '@nestjs/typeorm';
import { OrderModule } from './order.module';
import { OrderEntity } from './entities/order.entity';
import {
  OutboxEntity,
  ProcessedEventEntity,
} from '@app/common';

@Module({
  imports: [
    ConfigModule.forRoot({
      isGlobal: true,
      envFilePath: ['.env', '../.env'],
    }),
    TypeOrmModule.forRootAsync({
      imports: [ConfigModule],
      inject: [ConfigService],
      useFactory: (configService: ConfigService) => ({
        type: 'mysql',
        host: configService.get<string>('DB_HOST', 'localhost'),
        port: configService.get<number>('DB_PORT', 3306),
        username: configService.get<string>('DB_USERNAME', 'root'),
        password: configService.get<string>('DB_PASSWORD', '123456'),
        database: 'order_db', // Order Service uses order_db
        entities: [OrderEntity, OutboxEntity, ProcessedEventEntity],
        synchronize: false, // Don't auto-sync in demo (we use init-db.sql)
        logging: configService.get<string>('DB_LOGGING', 'false') === 'true',
      }),
    }),
    OrderModule,
  ],
})
export class AppModule {}
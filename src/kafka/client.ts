import { Kafka, type Producer, type Consumer, logLevel } from 'kafkajs';
import type { Env } from '../config/env.js';
import { logger } from './logger.js';

function buildKafka(env: Env): Kafka {
  return new Kafka({
    clientId: env.KAFKA_CLIENT_ID,
    brokers: env.KAFKA_BROKERS,
    ssl: env.KAFKA_SSL,
    sasl:
      env.KAFKA_SSL && env.KAFKA_SASL_USERNAME && env.KAFKA_SASL_PASSWORD
        ? {
            mechanism: 'plain',
            username: env.KAFKA_SASL_USERNAME,
            password: env.KAFKA_SASL_PASSWORD,
          }
        : undefined,
    // Suppress kafkajs internal logs – pino handles all service logging
    logLevel: logLevel.ERROR,
  });
}

export async function createProducer(env: Env): Promise<Producer> {
  const kafka = buildKafka(env);
  const producer = kafka.producer({
    // Idempotent producer prevents duplicate messages on broker retries
    idempotent: true,
    transactionTimeout: 30_000,
  });
  await producer.connect();
  logger.info('Kafka producer connected');
  return producer;
}

export async function createConsumer(env: Env): Promise<Consumer> {
  const kafka = buildKafka(env);
  const consumer = kafka.consumer({
    groupId: env.KAFKA_GROUP_ID,
    // Disable auto-commit – offsets are committed manually after successful
    // output or DLQ publish (at-least-once guarantee).
    sessionTimeout: 30_000,
    heartbeatInterval: 3_000,
  });
  await consumer.connect();
  logger.info({ groupId: env.KAFKA_GROUP_ID }, 'Kafka consumer connected');
  return consumer;
}

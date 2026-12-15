import './env.js';
import { Kafka, logLevel } from 'kafkajs';
import { config } from './config.js';

// Único punto donde se crea el cliente: todos los procesos usan la misma configuración.
export function createKafka(clientId: string): Kafka {
  return new Kafka({
    clientId,
    brokers: config.kafka.brokers,
    ssl: config.kafka.ssl,
    sasl: config.kafka.sasl,
    logLevel: logLevel.INFO,
  });
}

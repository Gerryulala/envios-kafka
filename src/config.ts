import './env.js';
import { readFileSync } from 'node:fs';
import { z } from 'zod';

// Variables de entorno validadas al arrancar: si algo falta, el proceso no inicia.
const env = z
  .object({
    KAFKA_BROKERS: z.string().default('localhost:9092'),
    KAFKA_CLIENT_ID: z.string().default('envios'),
    // Opcionales: solo se usan contra el broker de EC2 (TLS + SASL).
    KAFKA_SSL_CA_PATH: z.string().optional(),
    KAFKA_SASL_USERNAME: z.string().optional(),
    KAFKA_SASL_PASSWORD: z.string().optional(),
  })
  .parse(process.env);

export const topics = {
  events: 'shipments.events',
  latest: 'shipments.latest',
  retry: 'shipments.events.retry',
  dlt: 'shipments.events.dlt',
} as const;

export const config = {
  kafka: {
    clientId: env.KAFKA_CLIENT_ID,
    brokers: env.KAFKA_BROKERS.split(',').map((b) => b.trim()),
    ssl: env.KAFKA_SSL_CA_PATH ? { ca: [readFileSync(env.KAFKA_SSL_CA_PATH, 'utf8')] } : undefined,
    sasl: env.KAFKA_SASL_USERNAME
      ? {
          mechanism: 'scram-sha-256' as const,
          username: env.KAFKA_SASL_USERNAME,
          password: env.KAFKA_SASL_PASSWORD ?? '',
        }
      : undefined,
  },
};

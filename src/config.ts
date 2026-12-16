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
    // Postgres: idempotencia y último estado.
    POSTGRES_HOST: z.string().default('localhost'),
    POSTGRES_PORT: z.coerce.number().default(5433),
    POSTGRES_DB: z.string().default('envios'),
    POSTGRES_USER: z.string().default('envios'),
    POSTGRES_PASSWORD: z.string(),
    // Un grupo por consumidor: cada grupo recibe todos los eventos del tópico.
    GROUP_STATE: z.string().default('envios-state'),
    GROUP_STATE_RETRY: z.string().default('envios-state-retry'),
    GROUP_ALERTS: z.string().default('envios-alerts'),
    GROUP_REBUILD: z.string().default('envios-rebuild'),
    GROUP_STATS: z.string().default('envios-stats'),
    // Reintentos: número máximo de reintentos y base del backoff exponencial.
    RETRY_MAX_ATTEMPTS: z.coerce.number().int().positive().default(3),
    RETRY_BASE_DELAY_MS: z.coerce.number().int().positive().default(1000),
    // Nombres de tópicos (se sobrescriben en los tests para aislar los datos).
    TOPIC_EVENTS: z.string().default('shipments.events'),
    TOPIC_LATEST: z.string().default('shipments.latest'),
    TOPIC_RETRY: z.string().default('shipments.events.retry'),
    TOPIC_DLT: z.string().default('shipments.events.dlt'),
  })
  .parse(process.env);

export const topics = {
  events: env.TOPIC_EVENTS,
  latest: env.TOPIC_LATEST,
  retry: env.TOPIC_RETRY,
  dlt: env.TOPIC_DLT,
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
  postgres: {
    host: env.POSTGRES_HOST,
    port: env.POSTGRES_PORT,
    database: env.POSTGRES_DB,
    user: env.POSTGRES_USER,
    password: env.POSTGRES_PASSWORD,
  },
  groups: {
    state: env.GROUP_STATE,
    stateRetry: env.GROUP_STATE_RETRY,
    alerts: env.GROUP_ALERTS,
    rebuild: env.GROUP_REBUILD,
    stats: env.GROUP_STATS,
  },
  retry: {
    maxAttempts: env.RETRY_MAX_ATTEMPTS,
    baseDelayMs: env.RETRY_BASE_DELAY_MS,
  },
};

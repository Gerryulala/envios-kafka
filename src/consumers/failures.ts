import type { Producer } from 'kafkajs';
import { config, topics } from '../config.js';

// Cabeceras que describen el error y el origen del mensaje.
export const HEADERS = {
  attempt: 'x-retry-attempt',
  nextAttemptAt: 'x-next-attempt-at',
  originalTopic: 'x-original-topic',
  originalPartition: 'x-original-partition',
  originalOffset: 'x-original-offset',
  group: 'x-consumer-group',
  errorName: 'x-error-name',
  errorMessage: 'x-error-message',
  errorStack: 'x-error-stack',
  failedAt: 'x-failed-at',
} as const;

export interface MessageRef {
  key: Buffer | null;
  value: Buffer | null;
  topic: string;
  partition: number;
  offset: string;
}

export interface FailureContext {
  attempt: number;
  groupId: string;
  error: Error;
}

type HeaderValue = Buffer | string | (Buffer | string)[] | undefined;

export function headerToString(value: HeaderValue): string | undefined {
  if (value === undefined) return undefined;
  if (Array.isArray(value)) return value.map(String).join(',');
  return value.toString();
}

// Texto del error para logs y cabeceras. Un AggregateError (varios intentos de conexión
// fallidos) no trae mensaje propio: se usa el primer error interno.
export function errorText(error: Error): string {
  const inner = (error as AggregateError).errors?.[0] as Error | undefined;
  return error.message || inner?.message || error.name;
}

// Backoff exponencial: 1 s, 2 s, 4 s...
export function backoffMs(attempt: number): number {
  return config.retry.baseDelayMs * 2 ** (attempt - 1);
}

function originHeaders(ref: MessageRef): Record<string, string> {
  return {
    [HEADERS.originalTopic]: ref.topic,
    [HEADERS.originalPartition]: String(ref.partition),
    [HEADERS.originalOffset]: ref.offset,
  };
}

// El mensaje fallido se publica en el tópico de reintentos y el consumidor confirma su offset,
// así la partición principal no se bloquea. El backoff se materializa en x-next-attempt-at.
export async function sendToRetry(producer: Producer, ref: MessageRef, ctx: FailureContext): Promise<void> {
  await producer.send({
    topic: topics.retry,
    acks: -1,
    messages: [
      {
        key: ref.key,
        value: ref.value,
        headers: {
          ...originHeaders(ref),
          [HEADERS.attempt]: String(ctx.attempt),
          [HEADERS.nextAttemptAt]: String(Date.now() + backoffMs(ctx.attempt)),
          [HEADERS.group]: ctx.groupId,
          [HEADERS.errorName]: ctx.error.name,
          [HEADERS.errorMessage]: errorText(ctx.error).slice(0, 500),
        },
      },
    ],
  });
}

// Tras agotar los reintentos, o si el mensaje es irrecuperable, va al DLT con las cabeceras del error.
export async function sendToDlt(producer: Producer, ref: MessageRef, ctx: FailureContext): Promise<void> {
  await producer.send({
    topic: topics.dlt,
    acks: -1,
    messages: [
      {
        key: ref.key,
        value: ref.value,
        headers: {
          ...originHeaders(ref),
          [HEADERS.attempt]: String(ctx.attempt),
          [HEADERS.failedAt]: new Date().toISOString(),
          [HEADERS.group]: ctx.groupId,
          [HEADERS.errorName]: ctx.error.name,
          [HEADERS.errorMessage]: errorText(ctx.error).slice(0, 500),
          [HEADERS.errorStack]: (ctx.error.stack ?? '').slice(0, 2000),
        },
      },
    ],
  });
}

import { describe, expect, it } from 'vitest';
import { topics } from '../src/config.js';
import { HEADERS, headerToString, sendToDlt } from '../src/consumers/failures.js';
import { parseEvent, PoisonMessageError } from '../src/events/parse.js';
import { createKafka } from '../src/kafka.js';
import { createProducer } from '../src/producer.js';
import { waitFor } from './helpers.js';

const run = Date.now().toString(36);

describe('mensaje inválido al DLT', () => {
  it('un JSON inválido se rechaza como PoisonMessageError', () => {
    expect(() =>
      parseEvent(Buffer.from('TRK-INVALIDA'), Buffer.from('{"trackingId":"TRK-INVALIDA","status":"VOLANDO"')),
    ).toThrow(PoisonMessageError);
  });

  it('el mensaje fallido llega al DLT con las cabeceras del error', async () => {
    const kafka = createKafka(`test-dlt-${run}`);
    const producer = createProducer(kafka);
    const consumer = kafka.consumer({ groupId: `test-dlt-group-${run}` });
    const key = `TRK-DLT-${run}`;
    const value = Buffer.from('{"mal":true');
    try {
      await producer.connect();

      const error = new Error('JSON inválido de prueba');
      await sendToDlt(
        producer,
        { key: Buffer.from(key), value, topic: topics.events, partition: 0, offset: '0' },
        { attempt: 0, groupId: 'test-group', error },
      );

      await consumer.connect();
      await consumer.subscribe({ topic: topics.dlt, fromBeginning: true });
      let found: { value: Buffer | null; headers?: Record<string, Buffer | string | (Buffer | string)[] | undefined> } | undefined;
      await consumer.run({
        eachMessage: async ({ message }) => {
          if (message.key?.toString() === key) found = message;
        },
      });
      await waitFor(() => found !== undefined);

      expect(found!.value!.toString()).toBe('{"mal":true');
      expect(headerToString(found!.headers?.[HEADERS.errorName])).toBe('Error');
      expect(headerToString(found!.headers?.[HEADERS.errorMessage])).toBe('JSON inválido de prueba');
      expect(headerToString(found!.headers?.[HEADERS.group])).toBe('test-group');
      expect(headerToString(found!.headers?.[HEADERS.originalTopic])).toBe(topics.events);
    } finally {
      await consumer.disconnect().catch(() => undefined);
      await producer.disconnect().catch(() => undefined);
    }
  });
});

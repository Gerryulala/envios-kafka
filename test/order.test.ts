import { describe, expect, it } from 'vitest';
import { topics } from '../src/config.js';
import type { ShipmentStatus } from '../src/events/schema.js';
import { createKafka } from '../src/kafka.js';
import { createProducer, publishEvent } from '../src/producer.js';
import { buildEvent, waitFor } from './helpers.js';

const run = Date.now().toString(36);
const trackingA = `TRK-ORDER-A-${run}`;
const trackingB = `TRK-ORDER-B-${run}`;
const kafka = createKafka(`test-order-${run}`);

describe('orden por clave', () => {
  it('los eventos del mismo paquete caen en la misma partición y en orden', async () => {
    const producer = createProducer(kafka);
    const consumer = kafka.consumer({ groupId: `test-order-group-${run}` });
    try {
      await producer.connect();

      const base = Date.parse('2026-06-01T00:00:00.000Z');
      const statusesA: ShipmentStatus[] = ['RECOLECTADO', 'EN_TRANSITO', 'ENTREGADO'];
      const statusesB: ShipmentStatus[] = ['RECOLECTADO', 'ENTREGADO'];
      const events = [
        ...statusesA.map((status, i) => buildEvent(trackingA, status, new Date(base + i * 1000).toISOString())),
        ...statusesB.map((status, i) => buildEvent(trackingB, status, new Date(base + i * 1000).toISOString())),
      ];
      for (const event of events) await publishEvent(producer, event);

      await consumer.connect();
      await consumer.subscribe({ topic: topics.events, fromBeginning: true });

      const seen: Array<{ key: string; partition: number; offset: number; status: string }> = [];
      await consumer.run({
        eachMessage: async ({ partition, message }) => {
          seen.push({
            key: message.key?.toString() ?? '',
            partition,
            offset: Number(message.offset),
            status: (JSON.parse(message.value?.toString() ?? '{}') as { status: string }).status,
          });
        },
      });

      await waitFor(() => {
        const a = seen.filter((m) => m.key === trackingA).length;
        const b = seen.filter((m) => m.key === trackingB).length;
        return a === statusesA.length && b === statusesB.length;
      });

      const aSeen = seen.filter((m) => m.key === trackingA).sort((x, y) => x.offset - y.offset);
      const bSeen = seen.filter((m) => m.key === trackingB).sort((x, y) => x.offset - y.offset);

      // Mismo paquete -> misma partición.
      expect(new Set(aSeen.map((m) => m.partition)).size).toBe(1);
      expect(new Set(bSeen.map((m) => m.partition)).size).toBe(1);

      // Orden preservado dentro de la partición (offsets crecientes, estados en secuencia).
      expect(aSeen.map((m) => m.status)).toEqual(statusesA);
      expect(aSeen.map((m) => m.offset)).toEqual([...aSeen.map((m) => m.offset)].sort((x, y) => x - y));
      expect(bSeen.map((m) => m.status)).toEqual(statusesB);
    } finally {
      await consumer.disconnect().catch(() => undefined);
      await producer.disconnect().catch(() => undefined);
    }
  });
});

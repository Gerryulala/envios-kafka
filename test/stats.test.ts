import { afterAll, describe, expect, it } from 'vitest';
import { closePool, pool } from '../src/db.js';
import { createKafka } from '../src/kafka.js';
import { createProducer } from '../src/producer.js';
import { applyDelivery } from '../src/stats/store.js';
import { buildEvent } from './helpers.js';

const run = Date.now().toString(36);

describe('entregas por hora (ventanas de tiempo)', () => {
  afterAll(async () => {
    await closePool().catch(() => undefined);
  });

  it('cuenta entregas por hora y descarta duplicados', async () => {
    const groupId = `test-stats-${run}`;
    // applyDelivery no usa el productor, pero el tipo del contexto lo exige.
    const producer = createProducer(createKafka(`test-stats-kafka-${run}`));

    const e1 = buildEvent(`TRK-STATS-${run}-1`, 'ENTREGADO', '2026-06-01T10:15:00.000Z');
    const e2 = buildEvent(`TRK-STATS-${run}-2`, 'ENTREGADO', '2026-06-01T10:30:00.000Z');
    const e3 = buildEvent(`TRK-STATS-${run}-3`, 'ENTREGADO', '2026-06-01T11:05:00.000Z');

    const results = [
      await applyDelivery(e1, { groupId, producer }),
      await applyDelivery(e1, { groupId, producer }), // duplicado: no debe sumar
      await applyDelivery(e2, { groupId, producer }),
      await applyDelivery(e3, { groupId, producer }),
    ];

    expect(results[1]).toBe('duplicate');

    const { rows } = await pool.query<{ hour: Date; deliveries: string }>(
      'SELECT hour, deliveries FROM deliveries_per_hour ORDER BY hour',
    );
    // 10:xx -> 2 entregas, 11:xx -> 1 entrega
    expect(rows).toHaveLength(2);
    expect(rows[0].hour.toISOString()).toBe('2026-06-01T10:00:00.000Z');
    expect(Number(rows[0].deliveries)).toBe(2);
    expect(rows[1].hour.toISOString()).toBe('2026-06-01T11:00:00.000Z');
    expect(Number(rows[1].deliveries)).toBe(1);
  });
});

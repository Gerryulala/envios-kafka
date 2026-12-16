import { afterAll, describe, expect, it } from 'vitest';
import { closePool, pool } from '../src/db.js';
import { createKafka } from '../src/kafka.js';
import { createProducer } from '../src/producer.js';
import { applyEvent } from '../src/state/store.js';
import { buildEvent } from './helpers.js';

const run = Date.now().toString(36);
const kafka = createKafka(`test-idem-${run}`);

describe('idempotencia', () => {
  afterAll(async () => {
    await closePool().catch(() => undefined);
  });

  it('un evento duplicado genera un solo efecto', async () => {
    const producer = createProducer(kafka);
    const groupId = `test-state-${run}`;
    const event = buildEvent(`TRK-IDEM-${run}`, 'ENTREGADO', '2026-06-01T00:00:00.000Z');
    try {
      await producer.connect();

      const first = await applyEvent(event, { groupId, producer });
      const second = await applyEvent(event, { groupId, producer });

      expect(first).toBe('applied');
      expect(second).toBe('duplicate');

      const { rows } = await pool.query<{ status: string; last_event_id: string }>(
        'SELECT status, last_event_id FROM package_state WHERE tracking_id = $1',
        [event.trackingId],
      );
      expect(rows).toHaveLength(1);
      expect(rows[0].status).toBe('ENTREGADO');
      expect(rows[0].last_event_id).toBe(event.eventId);
    } finally {
      await producer.disconnect().catch(() => undefined);
    }
  });
});

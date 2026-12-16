import { pool } from '../db.js';
import type { ShipmentEvent } from '../events/schema.js';
import type { ProcessContext } from '../consumers/run.js';

// "Entregas por hora": el concepto de ventanas de tiempo de Kafka Streams.
// Cuenta los eventos ENTREGADO agrupados por la hora de occurredAt (ventana
// tumbling de 1 hora). La idempotencia usa el mismo patrón: processed_events
// con el grupo de este consumidor.
export async function applyDelivery(event: ShipmentEvent, { groupId }: ProcessContext): Promise<string> {
  if (event.status !== 'ENTREGADO') return 'ignorado';

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    const dedup = await client.query(
      `INSERT INTO processed_events (consumer_group, event_id)
       VALUES ($1, $2)
       ON CONFLICT (consumer_group, event_id) DO NOTHING
       RETURNING event_id`,
      [groupId, event.eventId],
    );
    if (dedup.rowCount === 0) {
      await client.query('COMMIT');
      return 'duplicate';
    }

    // Ventana de 1 hora: se trunca occurredAt a la hora.
    const occurredAtMs = new Date(event.occurredAt).getTime();
    const hour = new Date(Math.floor(occurredAtMs / 3_600_000) * 3_600_000).toISOString();

    await client.query(
      `INSERT INTO deliveries_per_hour (hour, deliveries) VALUES ($1, 1)
       ON CONFLICT (hour) DO UPDATE SET deliveries = deliveries_per_hour.deliveries + 1`,
      [hour],
    );

    await client.query('COMMIT');
    return `entregado (hora ${hour})`;
  } catch (error) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw error;
  } finally {
    client.release();
  }
}

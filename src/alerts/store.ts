import { pool } from '../db.js';
import type { ShipmentEvent } from '../events/schema.js';
import type { ProcessContext } from '../consumers/run.js';

// El consumidor de alertas solo registra una alerta cuando hay una incidencia.
// Usa la misma tabla processed_events pero con su propio grupo, así que la
// deduplicación es independiente de la del consumidor de estado.
export async function applyAlert(event: ShipmentEvent, { groupId }: ProcessContext): Promise<string> {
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

    if (event.status === 'INCIDENCIA') {
      await client.query('INSERT INTO alerts (tracking_id, event_id) VALUES ($1, $2)', [
        event.trackingId,
        event.eventId,
      ]);
      await client.query('COMMIT');
      return 'alerta creada';
    }

    await client.query('COMMIT');
    return 'sin alerta';
  } catch (error) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw error;
  } finally {
    client.release();
  }
}

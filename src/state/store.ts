import type { Producer } from 'kafkajs';
import { topics } from '../config.js';
import { pool } from '../db.js';
import type { ShipmentEvent, ShipmentState } from '../events/schema.js';

export interface ProcessContext {
  groupId: string;
  producer: Producer;
}

// 'applied'   el evento avanzó el estado y se publicó en shipments.latest
// 'duplicate' el eventId ya se había procesado; no se hizo nada
// 'stale'     el evento es más viejo que el estado actual; se registra pero no lo cambia
export type ApplyResult = 'applied' | 'duplicate' | 'stale';

export async function applyEvent(event: ShipmentEvent, { groupId, producer }: ProcessContext): Promise<ApplyResult> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // Idempotencia: si el eventId ya está registrado para este grupo, no se inserta fila.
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

    // Último estado: solo se sobrescribe si el evento es más reciente que el almacenado.
    // Así un evento viejo que vuelve por el tópico de reintentos no degrada el estado.
    const upsert = await client.query(
      `INSERT INTO package_state (tracking_id, status, last_event_id, occurred_at, location, note, updated_at)
       VALUES ($1, $2, $3, $4, $5, $6, now())
       ON CONFLICT (tracking_id) DO UPDATE
         SET status = EXCLUDED.status,
             last_event_id = EXCLUDED.last_event_id,
             occurred_at = EXCLUDED.occurred_at,
             location = EXCLUDED.location,
             note = EXCLUDED.note,
             updated_at = now()
         WHERE package_state.occurred_at < EXCLUDED.occurred_at
       RETURNING tracking_id`,
      [event.trackingId, event.status, event.eventId, event.occurredAt, event.location ?? null, event.note ?? null],
    );
    if (upsert.rowCount === 0) {
      await client.query('COMMIT');
      return 'stale';
    }

    // La proyección al tópico compactado ocurre dentro de la transacción:
    // - si falla, se revierte todo y el evento se reintenta;
    // - si el proceso muere después de publicar y antes del COMMIT, el evento se reprocesa
    //   y se publica otra vez, lo cual es inofensivo porque el compactado es un upsert por clave.
    const state: ShipmentState = {
      trackingId: event.trackingId,
      status: event.status,
      lastEventId: event.eventId,
      occurredAt: event.occurredAt,
      location: event.location,
      note: event.note,
    };
    await producer.send({
      topic: topics.latest,
      acks: -1,
      messages: [{ key: state.trackingId, value: JSON.stringify(state) }],
    });

    await client.query('COMMIT');
    return 'applied';
  } catch (error) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw error;
  } finally {
    client.release();
  }
}

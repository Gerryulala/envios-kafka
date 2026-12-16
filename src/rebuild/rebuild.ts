import { config, topics } from '../config.js';
import { pool } from '../db.js';
import { shipmentStateSchema, type ShipmentState } from '../events/schema.js';
import { createKafka } from '../kafka.js';
import { createLogger } from '../logger.js';

// Reconstruye el estado de todos los paquetes leyendo shipments.latest desde el
// inicio y lo compara con el estado real en Postgres. Devuelve el número de diferencias.
export async function rebuildState(): Promise<number> {
  const log = createLogger('rebuild');
  const kafka = createKafka('rebuild');
  const consumer = kafka.consumer({ groupId: config.groups.rebuild });
  const admin = kafka.admin();

  await consumer.connect();
  await admin.connect();

  // Marca de agua alta por partición: hasta dónde hay que leer.
  const endOffsets = new Map<number, number>();
  for (const { partition, high } of await admin.fetchTopicOffsets(topics.latest)) {
    endOffsets.set(partition, Number(high));
  }
  await admin.disconnect();

  await consumer.subscribe({ topic: topics.latest, fromBeginning: true });

  const rebuilt = new Map<string, ShipmentState>();
  const consumed = new Map<number, number>();

  const isCaughtUp = () =>
    [...endOffsets.entries()].every(([partition, high]) => (consumed.get(partition) ?? 0) >= high);

  let resolveCaughtUp!: () => void;
  const caughtUp = new Promise<void>((resolve) => {
    resolveCaughtUp = resolve;
  });

  await consumer.run({
    // Sin auto-commit y sin commit manual: este grupo nunca guarda offsets,
    // así que cada ejecución relee desde el principio.
    autoCommit: false,
    partitionsConsumedConcurrently: 6,
    eachMessage: async ({ partition, message }) => {
      const key = message.key?.toString('utf8');
      if (message.value === null) {
        if (key) rebuilt.delete(key); // tombstone: el paquete se eliminó
      } else {
        const state = shipmentStateSchema.parse(JSON.parse(message.value.toString('utf8')));
        rebuilt.set(state.trackingId, state);
      }
      consumed.set(partition, Number(message.offset) + 1);
      if (isCaughtUp()) resolveCaughtUp();
    },
  });

  await caughtUp;
  await consumer.disconnect();

  // Estado real en Postgres.
  const { rows } = await pool.query<{
    tracking_id: string;
    status: string;
    last_event_id: string;
    occurred_at: Date;
  }>('SELECT tracking_id, status, last_event_id, occurred_at FROM package_state');

  const real = new Map(rows.map((r) => [r.tracking_id, r]));
  let mismatches = 0;

  for (const trackingId of [...new Set([...rebuilt.keys(), ...real.keys()])].sort()) {
    const r = rebuilt.get(trackingId);
    const d = real.get(trackingId);
    const same =
      r !== undefined &&
      d !== undefined &&
      r.status === d.status &&
      r.lastEventId === d.last_event_id &&
      r.occurredAt === d.occurred_at.toISOString();

    if (same) {
      log(`${trackingId} OK`);
    } else {
      mismatches += 1;
      const realDesc = d ? `${d.status}/${d.last_event_id}/${d.occurred_at.toISOString()}` : 'ausente';
      log(`${trackingId} DIFERENTE reconstruido=${JSON.stringify(r)} real=${realDesc}`);
    }
  }

  log(`reconstruidos=${rebuilt.size} reales=${real.size} diferencias=${mismatches}`);
  return mismatches;
}

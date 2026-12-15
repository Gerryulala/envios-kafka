import { randomUUID } from 'node:crypto';
import { topics } from '../config.js';
import { shipmentEventSchema, type ShipmentStatus } from '../events/schema.js';
import { createKafka } from '../kafka.js';
import { createProducer, publishEvent } from '../producer.js';

const args = process.argv.slice(2);
const hasFlag = (name: string) => args.includes(name);
const getValue = (name: string) => {
  const i = args.indexOf(name);
  return i >= 0 ? args[i + 1] : undefined;
};

function buildEvent(trackingId: string, status: string) {
  // parse() valida contra el esquema: si el evento no cumple, no se publica.
  return shipmentEventSchema.parse({
    eventId: randomUUID(),
    trackingId,
    status,
    occurredAt: new Date().toISOString(),
  });
}

async function main() {
  const producer = createProducer(createKafka('envios-producer'));
  await producer.connect();

  try {
    if (hasFlag('--invalid')) {
      // A propósito: JSON truncado que no cumple el esquema. Sirve para la prueba del DLT.
      await producer.send({
        topic: topics.events,
        acks: -1,
        messages: [{ key: 'TRK-INVALIDO', value: '{"trackingId":"TRK-INVALIDO","status":"VOLANDO"' }],
      });
      console.log('Publicado mensaje inválido');
      return;
    }

    if (hasFlag('--demo')) {
      const statuses: ShipmentStatus[] = ['RECOLECTADO', 'EN_TRANSITO', 'ENTREGADO'];
      for (const n of [1, 2, 3]) {
        const trackingId = `TRK-${1000 + n}`;
        for (const status of statuses) {
          const event = buildEvent(trackingId, status);
          await publishEvent(producer, event);
          console.log(`Publicado ${trackingId} ${status} ${event.eventId}`);
        }
      }
      return;
    }

    const trackingId = getValue('--tracking');
    const status = getValue('--status');
    if (!trackingId || !status) {
      console.error('Uso: npm run produce -- --tracking TRK-1 --status EN_TRANSITO');
      console.error('     npm run produce -- --demo | --invalid');
      process.exitCode = 1;
      return;
    }

    const event = buildEvent(trackingId, status);
    const times = hasFlag('--repeat') ? 2 : 1; // --repeat publica el mismo eventId dos veces
    for (let i = 0; i < times; i++) {
      await publishEvent(producer, event);
      console.log(`Publicado ${trackingId} ${status} ${event.eventId} (${i + 1}/${times})`);
    }
  } finally {
    await producer.disconnect();
  }
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});

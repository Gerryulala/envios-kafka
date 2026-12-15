import type { Kafka, Producer } from 'kafkajs';
import { topics } from './config.js';
import type { ShipmentEvent } from './events/schema.js';

export function createProducer(kafka: Kafka): Producer {
  return kafka.producer({
    // Idempotente: el broker descarta reenvíos de una misma secuencia de producción.
    // Con maxInFlightRequests <= 5 kafkajs conserva el orden aunque haya reintentos.
    idempotent: true,
    maxInFlightRequests: 5,
    retry: { retries: Number.MAX_SAFE_INTEGER },
  });
}

export async function publishEvent(producer: Producer, event: ShipmentEvent): Promise<void> {
  await producer.send({
    topic: topics.events,
    acks: -1, // acks=all
    messages: [{ key: event.trackingId, value: JSON.stringify(event) }],
  });
}

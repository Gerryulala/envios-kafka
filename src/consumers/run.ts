import type { Producer } from 'kafkajs';
import { config, topics } from '../config.js';
import { closePool } from '../db.js';
import { parseEvent, PoisonMessageError } from '../events/parse.js';
import type { ShipmentEvent } from '../events/schema.js';
import { createKafka } from '../kafka.js';
import { createLogger } from '../logger.js';
import { createProducer } from '../producer.js';
import { sleep } from '../utils.js';
import { HEADERS, errorText, headerToString, sendToDlt, sendToRetry } from './failures.js';

export interface ProcessContext {
  groupId: string;
  producer: Producer;
}

// Procesa un evento válido y devuelve una descripción corta del resultado (para el log).
export type ProcessEvent = (event: ShipmentEvent, ctx: ProcessContext) => Promise<string>;

export interface RunConsumerOptions {
  instanceId: string;
  groupId: string;
  // 'events' consume shipments.events; 'retry' consume shipments.events.retry y respeta el backoff.
  source: 'events' | 'retry';
  process: ProcessEvent;
}

export async function runConsumer({ instanceId, groupId, source, process: processEvent }: RunConsumerOptions): Promise<void> {
  const name = `${source === 'events' ? 'consume' : 'retry'}-${instanceId}`;
  const log = createLogger(name);
  const topic = source === 'events' ? topics.events : topics.retry;

  const kafka = createKafka(name);
  const consumer = kafka.consumer({ groupId });
  const producer = createProducer(kafka);

  // Reparto de particiones: es la evidencia del rebalanceo.
  consumer.on(consumer.events.REBALANCING, () => log('rebalanceo iniciado'));
  consumer.on(consumer.events.GROUP_JOIN, (event) => {
    const partitions = event.payload.memberAssignment[topic] ?? [];
    log(`rebalanceo: particiones asignadas [${partitions.join(', ')}]`);
  });
  consumer.on(consumer.events.CRASH, (event) => log(`consumidor caído: ${event.payload.error.message}`));

  await consumer.connect();
  await producer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });
  log(`grupo ${groupId}, tópico ${topic}`);

  await consumer.run({
    autoCommit: false, // el offset se confirma a mano, después de procesar
    // En el tópico de reintentos cada partición espera su backoff sin frenar a las demás.
    partitionsConsumedConcurrently: source === 'retry' ? 6 : 1,
    eachMessage: async ({ topic: messageTopic, partition, message, heartbeat }) => {
      const where = `${messageTopic}[${partition}]@${message.offset}`;
      const attempt = source === 'retry' ? Number(headerToString(message.headers?.[HEADERS.attempt]) ?? 0) : 0;

      if (source === 'retry') {
        // Backoff: se espera hasta x-next-attempt-at. No se puede pausar y volver, porque
        // kafkajs no reentrega lo ya descargado; hay que esperar dentro del handler,
        // enviando heartbeats para seguir en el grupo.
        const nextAttemptAt = Number(headerToString(message.headers?.[HEADERS.nextAttemptAt]) ?? 0);
        for (let waitMs = nextAttemptAt - Date.now(); waitMs > 0; waitMs = nextAttemptAt - Date.now()) {
          await sleep(Math.min(waitMs, 3000));
          await heartbeat();
        }
      }

      const ref = { key: message.key, value: message.value, topic: messageTopic, partition, offset: message.offset };
      try {
        const event = parseEvent(message.key, message.value);
        const result = await processEvent(event, { groupId, producer });
        log(`${where} ${event.trackingId} ${event.status} -> ${result}`);
      } catch (error) {
        const failure = error as Error;
        if (!(failure instanceof PoisonMessageError) && attempt < config.retry.maxAttempts) {
          await sendToRetry(producer, ref, { attempt: attempt + 1, groupId, error: failure });
          log(`${where} fallo reintentable (${errorText(failure)}); enviado a ${topics.retry}, intento ${attempt + 1}`);
        } else {
          await sendToDlt(producer, ref, { attempt, groupId, error: failure });
          log(`${where} enviado a ${topics.dlt}: ${errorText(failure)}`);
        }
      }

      // Commit manual: solo después de procesar o de derivar el mensaje a retry/DLT.
      // Si falla (por ejemplo en mitad de un rebalanceo), el mensaje se reprocesa
      // y la idempotencia por eventId descarta el duplicado.
      try {
        await consumer.commitOffsets([
          { topic: messageTopic, partition, offset: (BigInt(message.offset) + 1n).toString() },
        ]);
      } catch (error) {
        log(`${where} no se pudo confirmar el offset (${(error as Error).message})`);
      }
    },
  });

  // Apagado ordenado: se deja el grupo de inmediato y el resto se rebalancea sin esperar el timeout.
  const shutdown = async (signal: string) => {
    log(`${signal}: cerrando y dejando el grupo`);
    await consumer.disconnect();
    await producer.disconnect();
    await closePool();
    process.exit(0);
  };
  process.once('SIGINT', () => void shutdown('SIGINT'));
  process.once('SIGTERM', () => void shutdown('SIGTERM'));
}

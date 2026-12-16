import '../src/env.js'; // carga .env y silencia el aviso del partitioner de kafkajs
import { readFileSync } from 'node:fs';
import { Kafka } from 'kafkajs';
import pg from 'pg';
import { testTopics, TEST_DB } from './constants.js';

// Se ejecuta una vez antes de correr los tests: crea los tópicos y la base de datos de prueba.
export default async function globalSetup(): Promise<void> {
  const kafka = new Kafka({
    clientId: 'test-setup',
    brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
  });
  const admin = kafka.admin();
  await admin.connect();
  const definitions = [
    { topic: testTopics.events, numPartitions: 3, replicationFactor: 1 },
    {
      topic: testTopics.latest,
      numPartitions: 3,
      replicationFactor: 1,
      configEntries: [{ name: 'cleanup.policy', value: 'compact' }],
    },
    { topic: testTopics.retry, numPartitions: 3, replicationFactor: 1 },
    { topic: testTopics.dlt, numPartitions: 3, replicationFactor: 1 },
  ];
  // Solo se crean los que faltan, para no loguear errores de "ya existe" en cada corrida.
  const existing = await admin.listTopics();
  const missing = definitions.filter((d) => !existing.includes(d.topic));
  if (missing.length > 0) {
    await admin.createTopics({ waitForLeaders: true, topics: missing });
  }
  await admin.disconnect();

  const base = {
    host: process.env.POSTGRES_HOST ?? 'localhost',
    port: Number(process.env.POSTGRES_PORT ?? 5433),
    user: process.env.POSTGRES_USER ?? 'envios',
    password: process.env.POSTGRES_PASSWORD ?? 'change-me',
  };

  // Base de datos de prueba: se recrea en cada ejecución.
  const adminClient = new pg.Client({ ...base, database: process.env.POSTGRES_DB ?? 'envios' });
  await adminClient.connect();
  await adminClient.query(`DROP DATABASE IF EXISTS ${TEST_DB} WITH (FORCE)`);
  await adminClient.query(`CREATE DATABASE ${TEST_DB}`);
  await adminClient.end();

  const client = new pg.Client({ ...base, database: TEST_DB });
  await client.connect();
  await client.query(readFileSync(new URL('../infra/init-db.sql', import.meta.url), 'utf8'));
  await client.end();
}

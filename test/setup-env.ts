import { testTopics, TEST_DB } from './constants.js';

// Se ejecuta antes de que los tests importen src/config: apunta la app a los recursos de prueba.
// dotenv no sobrescribe variables que ya existen en process.env.
process.env.TOPIC_EVENTS = testTopics.events;
process.env.TOPIC_LATEST = testTopics.latest;
process.env.TOPIC_RETRY = testTopics.retry;
process.env.TOPIC_DLT = testTopics.dlt;
process.env.POSTGRES_DB = TEST_DB;

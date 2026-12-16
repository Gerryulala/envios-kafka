import { config } from '../config.js';
import { runConsumer } from '../consumers/run.js';
import { applyEvent } from '../state/store.js';

// INSTANCE_ID distingue las instancias del mismo grupo en los logs (evidencia del reparto).
const instanceId = process.env.INSTANCE_ID ?? String(process.pid);

await runConsumer({
  instanceId,
  groupId: config.groups.state,
  source: 'events',
  process: applyEvent,
});

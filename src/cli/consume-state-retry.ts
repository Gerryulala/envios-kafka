import { config } from '../config.js';
import { runConsumer } from '../consumers/run.js';
import { applyEvent } from '../state/store.js';

const instanceId = process.env.INSTANCE_ID ?? String(process.pid);

await runConsumer({
  instanceId,
  groupId: config.groups.stateRetry,
  source: 'retry',
  process: applyEvent,
});

import { config } from '../config.js';
import { runConsumer } from '../consumers/run.js';
import { applyDelivery } from '../stats/store.js';

const instanceId = process.env.INSTANCE_ID ?? String(process.pid);

await runConsumer({
  instanceId,
  groupId: config.groups.stats,
  source: 'events',
  process: applyDelivery,
});

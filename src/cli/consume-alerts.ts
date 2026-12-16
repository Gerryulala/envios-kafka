import { config } from '../config.js';
import { runConsumer } from '../consumers/run.js';
import { applyAlert } from '../alerts/store.js';

const instanceId = process.env.INSTANCE_ID ?? String(process.pid);

await runConsumer({
  instanceId,
  groupId: config.groups.alerts,
  source: 'events',
  process: applyAlert,
});

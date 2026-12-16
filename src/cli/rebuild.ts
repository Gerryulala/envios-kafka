import { closePool } from '../db.js';
import { rebuildState } from '../rebuild/rebuild.js';

const mismatches = await rebuildState();
await closePool();
process.exit(mismatches === 0 ? 0 : 1);

import pg from 'pg';
import { config } from './config.js';

export const pool = new pg.Pool({
  host: config.postgres.host,
  port: config.postgres.port,
  database: config.postgres.database,
  user: config.postgres.user,
  password: config.postgres.password,
  max: 10,
});

export async function closePool(): Promise<void> {
  await pool.end();
}

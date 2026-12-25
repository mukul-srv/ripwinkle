import { permanent } from "./errors.ts";
import type { StepInfo } from "./context.ts";
import { plain } from "./json.ts";

/** Creates the table that tx needs in your database, or renames the one of the project's old name. */
export const effectsSchema = `DO $$ BEGIN
	IF to_regclass('ripwinkle_effects') IS NULL THEN
		ALTER TABLE IF EXISTS stepwell_effects RENAME TO ripwinkle_effects;
	END IF;
END $$;
CREATE TABLE IF NOT EXISTS ripwinkle_effects (
	key text PRIMARY KEY,
	result json,
	created_at timestamptz NOT NULL DEFAULT now()
)`;

/** One connection, such as a PoolClient of pg. */
export interface TxClient {
  query(sql: string, values?: unknown[]): Promise<{ rows: any[] }>;
  release(broken?: boolean): void;
}

/** Such as a Pool of pg. */
export interface TxPool<C extends TxClient = TxClient> {
  connect(): Promise<C>;
}

/**
 * Used inside a step or a compensation, runs fn in a transaction that also
 * stores the result under the key of the step. Its effect happens exactly once:
 * a later attempt returns the stored result. It needs effectsSchema.
 */
export async function tx<C extends TxClient, O>(step: StepInfo, pool: TxPool<C>, fn: (client: C) => Promise<O>): Promise<O> {
  if (!step?.key) throw permanent(new Error("ripwinkle: tx outside a step"));
  const client = await pool.connect();
  let broken = true;
  try {
    await client.query("BEGIN");
    let result: O;
    try {
      // waits for another attempt that is still in its transaction
      const { rows } = await client.query("INSERT INTO ripwinkle_effects (key) VALUES ($1) ON CONFLICT DO NOTHING RETURNING key", [step.key]);
      if (rows.length === 0) {
        result = (await client.query("SELECT result FROM ripwinkle_effects WHERE key = $1", [step.key])).rows[0].result;
      } else {
        result = plain(await fn(client));
        await client.query("UPDATE ripwinkle_effects SET result = $2 WHERE key = $1", [step.key, JSON.stringify(result)]);
      }
    } catch (e) {
      await client.query("ROLLBACK");
      broken = false;
      throw e;
    }
    await client.query("COMMIT");
    broken = false;
    return result;
  } finally {
    client.release(broken); // a connection in an unknown state does not go back to the pool
  }
}

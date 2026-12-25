import type { History, StoredEvent } from "./client.ts";
import { Execution, silent, type Task, type Workflow } from "./context.ts";
import { RipwinkleError } from "./errors.ts";

/**
 * Checks that a workflow function can continue a run with this history: the
 * promise is rejected with the reason why a worker would block the run. No step
 * runs. The function may do more than the history has, and may end the run in
 * another way.
 */
export async function replay(history: History, workflow: Workflow<any, any>): Promise<void> {
  const { id, workflow: name, input } = history.run;
  const resets: number[] = [];
  const reset = new Map<number, string>();
  let live: StoredEvent[] = [];
  for (const e of history.events) {
    if (e.type !== "reset") {
      live.push(e);
      continue;
    }
    const { seqs = [], from_seq: from }: { seqs?: number[]; from_seq?: number } = e.data ?? {};
    if (from != null) resets.push(from);
    live = live.filter(({ seq, fp }) => {
      const gone = seq !== null && (seqs?.includes(seq) || (from != null && seq >= from));
      if (gone) reset.set(seq, fp ?? "");
      return !gone;
    });
  }
  for (const e of live) if (e.seq !== null) reset.delete(e.seq);

  const task: Task = {
    run: { id, workflow: name, input, lease_until: new Date().toISOString() }, epoch: 0, lease_ms: 3_600_000,
    events: live, resets, reset_positions: [...reset].map(([seq, fp]) => ({ seq, fp })),
  };
  const x = new Execution(null, silent, task);
  if (!(await x.rerun(workflow))) throw new Error("ripwinkle: the replay does not end");
  const { broken, past } = x.replay!;
  if (broken) throw new RipwinkleError("blocked", broken);
  const left = x.unused();
  if (past && left) throw new Error(`ripwinkle: cannot check the history from "${left.name}" on: the workflow ${past} first`);
}

import { AsyncLocalStorage } from "node:async_hooks";
import crypto from "node:crypto";
import { syncBuiltinESMExports } from "node:module";
import timers from "node:timers/promises";

/** What workflow code gets in place of the clock and of randomness. */
export interface Replayable {
  now(): Date;
  uuid(): string;
  random(): number;
}

/** Holds the run whose workflow code is asking, and nothing inside its steps. */
export const running = new AsyncLocalStorage<Replayable | undefined>();

/** Runs code of steps and of the SDK, with the real clock, timers and fetch. */
export const outside = <T>(f: () => T): T => running.run(undefined, f);

let patched = false;

/** Makes the globals replayable in workflow code. Other code sees no change. */
export function patchGlobals(): void {
  if (patched) return;
  patched = true;

  const patch = (target: any, name: string, replace: (c: Replayable) => unknown) =>
    Object.defineProperty(target, name, {
      configurable: true, enumerable: true, writable: true,
      value: new Proxy(target[name], {
        apply(real, self, args) {
          const c = running.getStore();
          return c ? replace(c) : Reflect.apply(real, self, args);
        },
      }),
    });
  const refuse = (what: string, use: string) => () => {
    throw new Error(`ripwinkle: ${what} is not replayable in workflow code: use ${use}`);
  };

  patch(Date, "now", (c) => c.now().getTime());
  // good for differences only, which is all that it is for
  patch(performance, "now", (c) => c.now().getTime());
  patch(Math, "random", (c) => c.random());
  for (const target of [globalThis.crypto, crypto]) patch(target, "randomUUID", (c) => c.uuid());
  patch(globalThis, "fetch", refuse("fetch", "http, or fetch inside a step"));
  for (const target of [globalThis, timers]) patch(target, "setTimeout", refuse("setTimeout", "sleep"));
  for (const name of ["setInterval", "setImmediate"]) patch(globalThis, name, refuse(name, "sleep"));
  syncBuiltinESMExports();

  const RealDate = Date;
  globalThis.Date = new Proxy(RealDate, {
    apply: () => new Date().toString(),
    construct(real, args, target) {
      const c = args.length === 0 ? running.getStore() : undefined;
      return Reflect.construct(real, c ? [c.now().getTime()] : args, target);
    },
  });
  RealDate.prototype.constructor = Date;
}

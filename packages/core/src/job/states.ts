import type { JobState } from '../store/types.js';

export type { JobState };

export const TERMINAL_STATES: readonly JobState[] = ['completed', 'failed', 'cancelled'];

export function isTerminal(state: JobState): boolean {
  return TERMINAL_STATES.includes(state);
}

/** The state a reader sees: a delayed job whose `runAt` has passed is waiting. */
export function effectiveState(rec: { state: JobState; runAt: number }, now: number): JobState {
  return rec.state === 'delayed' && rec.runAt <= now ? 'waiting' : rec.state;
}

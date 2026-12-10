import type { JobChange, StoreEvent } from '../store/contract.js';
import { deriveProgress } from '../job/progress.js';
import type { ClusterEvent, ClusterEventName } from './cluster-types.js';

/**
 * The id shared by a pushed and a polled observation of one write: the job's attempt, the write's store time (whole
 * milliseconds) and the event. Not `rev`: lease renewals and progress raise it without a new state, and polling reads
 * the row's current one.
 */
export function eventIdOf(namespace: string, queue: string, jobId: string | undefined, attempt: number, at: number, event: string): string {
  return `${namespace}:${queue}:${jobId ?? '-'}:${attempt}:${Math.floor(at)}:${event}`;
}

const retries = (to: string | undefined): boolean => to === 'waiting' || to === 'delayed';

/** The cluster events one store event record stands for, in order. Unknown or silent ops give none. */
export function clusterEventsOf(namespace: string, r: StoreEvent): ClusterEvent[] {
  const make = (event: ClusterEventName, extra: Partial<ClusterEvent> = {}): ClusterEvent => ({
    // progress and pause are pushed only and can repeat within one millisecond: their `rev` tells them apart
    eventId: eventIdOf(namespace, r.queue, r.jobId, r.attempt ?? 0, r.at, event) + (event === 'progress' || r.op === 'setPaused' ? `:${r.rev}` : ''),
    event,
    queue: r.queue,
    ...(r.jobId !== undefined && { jobId: r.jobId }),
    ...(r.to !== undefined && { state: r.to }),
    ...(r.attempt !== undefined && { attempt: r.attempt }),
    at: r.at,
    origin: { podId: r.podId, ...(r.workerId !== undefined && { workerId: r.workerId }) },
    ...extra,
  });
  const ended = (): ClusterEvent[] => {
    const out = [make('failed')];
    if (r.reason === 'dead-letter') out.push(make('deadLettered', { reason: r.reason }));
    return out;
  };
  switch (r.op) {
    case 'add': {
      if (r.reason?.startsWith('duplicate:')) {
        const state = r.to ?? r.from;
        return [make('duplicate', { reason: r.reason.slice('duplicate:'.length), ...(state !== undefined && { state }) })];
      }
      return retries(r.to) ? [make('added')] : [];
    }
    case 'fireSchedule': return [make('added')];
    case 'claim': return [make('active')];
    case 'complete': return [make('completed')];
    case 'fail': return retries(r.to) ? [make('retrying')] : r.to === 'failed' ? ended() : [];
    case 'sweep': return r.to === 'failed' ? [make('stalled'), ...ended()] : [make('stalled')];
    case 'cancel': return [make('cancelled')];
    case 'setProgress': {
      const progress = r.progress === undefined ? null : deriveProgress({ value: r.progress, updatedAt: r.at }, null, JSON.parse);
      return [make('progress', progress ? { progress } : {})];
    }
    case 'setPaused': return r.reason === 'paused' || r.reason === 'resumed' ? [make(r.reason)] : [];
    default: return [];
  }
}

/** The cluster event a polled change stands for: a state observation. The pod id of its origin is empty. */
export function polledEventOf(namespace: string, queue: string, c: JobChange): ClusterEvent | undefined {
  let event: ClusterEventName;
  switch (c.state) {
    case 'active': case 'completed': case 'failed': case 'cancelled': event = c.state; break;
    case 'waiting': case 'delayed': event = c.attempt > 0 ? 'retrying' : 'added'; break;
    default: return undefined;
  }
  return {
    eventId: eventIdOf(namespace, queue, c.jobId, c.attempt, c.updatedAt, event),
    event, queue, jobId: c.jobId, state: c.state, attempt: c.attempt, at: c.updatedAt, origin: { podId: '' },
  };
}

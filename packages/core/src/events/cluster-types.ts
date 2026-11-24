import type { JobState } from '../store/contract.js';
import type { JobProgress } from '../worker/progress.js';
import type { EventOrigin } from './types.js';

/** The events a cluster listener receives. `resync` tells it that events may have been missed. */
export type ClusterEventName =
  | 'added' | 'duplicate' | 'active' | 'progress' | 'retrying' | 'completed' | 'failed'
  | 'deadLettered' | 'cancelled' | 'stalled' | 'paused' | 'resumed' | 'resync';

/** One cluster-wide event. It names what changed and carries no job data, result or error. */
export interface ClusterEvent {
  /** Same for the pushed and the polled observation of one write; listeners can drop repeats by it. */
  eventId: string;
  /** What happened. */
  event: ClusterEventName;
  /** The queue. */
  queue: string;
  /** The job, when the event is about one job. */
  jobId?: string;
  /** The job's state after the write. */
  state?: JobState;
  /** The job's attempt number after the write. */
  attempt?: number;
  /** Why, for events that have a reason (a duplicate action, a dead-letter reason). */
  reason?: string;
  /** The stored progress, for `progress` events that carry it. */
  progress?: JobProgress;
  /** Store time of the write. */
  at: number;
  /** The pod (and worker) that wrote; the pod id is empty for a polled observation. */
  origin: EventOrigin;
}

/** The state of the cluster event feed. */
export interface ClusterStatus {
  /** How events arrive. */
  mode: 'notify' | 'polling' | 'off';
  /** Whether the feed is currently connected. */
  connected: boolean;
  /** Store time of the last event received. */
  lastEventAt?: number;
}

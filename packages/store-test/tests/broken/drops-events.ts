import { MemoryStore, type Scope, type StoreEventHandlers } from '@sureq/core';
import { inject } from './inject.js';

// The channel connects but never delivers a record.
class DropsEvents extends MemoryStore {
  override async subscribeEvents(scope: Scope, handlers: StoreEventHandlers): Promise<() => Promise<void>> {
    return super.subscribeEvents(scope, { onEvent: () => {}, onStatus: (s) => handlers.onStatus(s) });
  }
}

export const dropsEvents = inject(
  'dropsEvents',
  ['subscribeEvents'],
  [
    'events: a completed job on store A reaches a subscriber on store B',
    'events: a write that does not commit publishes nothing',
    'events: publish false suppresses the record',
    'events: each transition publishes the op, states and revision the contract lists',
    'events: repeated progress of one attempt publishes distinct revisions',
    'events: setProgress with publish false publishes nothing',
    'events: pause and resume publish setPaused records',
    'events: a subscriber hears only its own queue',
  ],
  DropsEvents,
);

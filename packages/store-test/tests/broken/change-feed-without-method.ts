import { MemoryStore } from '@sureq/core';
import { inject } from './inject.js';

// Declares changeFeed but has no changedSince method.
class ChangeFeedWithoutMethod extends MemoryStore {
  constructor(opts: { clock?: () => number }) {
    super(opts);
    Object.defineProperty(this, 'changedSince', { value: undefined });
  }
}

export const changeFeedWithoutMethod = inject(
  'changeFeedWithoutMethod',
  ['constructor'],
  [
    'changefeed: changes come in change order with a resumable cursor',
    'changefeed: lookback returns changes again and paging ends with more false',
    'changefeed: a malformed cursor is refused',
  ],
  ChangeFeedWithoutMethod,
);

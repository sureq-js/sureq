import { describe, expect, it } from 'vitest';
import { MemoryStore } from '../../src/store/memory/memory-store.js';

const scope = { namespace: 'n', queue: 'q' };

describe('memstore setProgress request', () => {
  it('memstore: setProgress accepts publish true or false and refuses another value', async () => {
    const store = new MemoryStore({ clock: () => 1000 });
    await store.open();
    const req = { id: 'missing', token: 1, progress: 'p' };
    await expect(store.setProgress(scope, { ...req, publish: true })).resolves.toMatchObject({ ok: false });
    await expect(store.setProgress(scope, { ...req, publish: false })).resolves.toMatchObject({ ok: false });
    await expect(store.setProgress(scope, { ...req, publish: 1 } as never)).rejects.toMatchObject({ code: 'STORE_BAD_REQUEST' });
    await expect(store.setProgress(scope, { ...req, publish: 'yes' } as never)).rejects.toMatchObject({ code: 'STORE_BAD_REQUEST' });
  });
});

import { spawn, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import Database from 'better-sqlite3';
import { expect, it, onTestFinished } from 'vitest';

const cwd = resolve(import.meta.dirname, '..');

it('sqlite: processes killed at random lose no acknowledged job, finish none twice and leave no half-written state', { timeout: 120_000 }, async () => {
  const dir = mkdtempSync(join(tmpdir(), 'sureq-sqlite-kill-'));
  const path = join(dir, 'jobs.db');
  const live = new Set<ChildProcess>();
  onTestFinished(() => {
    for (const p of live) p.kill('SIGKILL');
    rmSync(dir, { recursive: true, force: true });
  });
  const added: string[] = [];
  const done: string[] = [];
  let errors = '';

  const start = (name: string): { pod: ChildProcess; exited: Promise<unknown[]> } => {
    const pod = spawn(process.execPath, ['--import', 'tsx', 'tests/helpers/pod.ts', path, name], { cwd, stdio: ['pipe', 'pipe', 'pipe'] });
    live.add(pod);
    let rest = '';
    pod.stdout!.setEncoding('utf8').on('data', (text: string) => {
      const lines = (rest + text).split('\n');
      rest = lines.pop()!; // a killed process may leave half a line, which was never a full acknowledgement
      for (const [word, ...ids] of lines.map((l) => l.split(' '))) if (word === 'added') added.push(...ids); else if (word === 'done') done.push(...ids);
    });
    pod.stderr!.setEncoding('utf8').on('data', (text: string) => (errors += text));
    // close, not exit: the output is read to its end
    return { pod, exited: once(pod, 'close').finally(() => live.delete(pod)) };
  };

  // three at a time, each killed after its first writes at a random moment; the first three also race to create the file
  let n = 0;
  const lane = async (): Promise<void> => {
    for (let round = 0; round < 6; round++) {
      const { pod, exited } = start(`p${n++}`);
      await Promise.race([once(pod.stdout!, 'data'), exited]);
      await new Promise((r) => setTimeout(r, 100 + Math.random() * 400));
      pod.kill('SIGKILL');
      await exited;
    }
  };
  await Promise.all([lane(), lane(), lane()]);
  expect(errors).toBe('');

  const last = start('last');
  last.pod.stdin!.write('drain\n');
  expect(await last.exited, errors).toEqual([0, null]);

  expect(added.length).toBeGreaterThan(50);
  expect(new Set(done).size, 'no job is finished twice').toBe(done.length);
  const db = new Database(path);
  try {
    expect(db.pragma('integrity_check', { simple: true })).toBe('ok');
    const states = new Map((db.prepare('SELECT id, state FROM sureq_jobs').all() as Array<{ id: string; state: string }>).map((r) => [r.id, r.state]));
    expect(added.filter((id) => states.get(id) !== 'completed'), 'every acknowledged job is there and finished').toEqual([]);
    expect([...states.values()].every((state) => state === 'completed')).toBe(true);
    // an atomic add of three is there whole or not at all, also when the process died before it heard back
    expect(states.size % 3).toBe(0);
    expect(db.prepare("SELECT n FROM sureq_totals WHERE state = 'completed'").pluck().get()).toBe(states.size);
  } finally {
    db.close();
  }
});

import { describe, expect, it } from 'vitest';
import { compareCodePoints } from '../../src/store/memory/schedules.js';

// UTF-8 byte order is code point order, so Buffer.compare is the reference.
const reference = (a: string, b: string): number => Buffer.compare(Buffer.from(a), Buffer.from(b));
const sign = (n: number): number => Math.sign(n);

describe('compareCodePoints', () => {
  it('memory store: keys order by code point, so a character above U+FFFF sorts after U+E000 to U+FFFF', () => {
    expect(['\u{1F600}', '�', '', 'z', 'a'].sort(compareCodePoints)).toEqual(['a', 'z', '', '�', '\u{1F600}']);
    expect(compareCodePoints('ab', 'abc')).toBeLessThan(0);
    expect(compareCodePoints('\u{1F600}', '\u{1F600}')).toBe(0);
  });

  it('memory store: code point order matches UTF-8 byte order for random well-formed strings', () => {
    const pool = ['a', 'z', 'é', '中', '', '�', '￿', '\u{10000}', '\u{1F600}', '\u{10FFFF}'];
    let seed = 7;
    // 32-bit LCG with Math.imul, so no bits are lost; its high bits are the well-mixed ones
    const next = (n: number): number => ((seed = (Math.imul(seed, 1103515245) + 12345) >>> 0), (seed >>> 16) % n);
    const word = (): string => Array.from({ length: next(4) }, () => pool[next(pool.length)]).join('');
    let both = 0;
    for (let i = 0; i < 2000; i++) {
      const a = word();
      const b = word();
      if (a !== '' && b !== '' && a !== b) both++;
      expect(sign(compareCodePoints(a, b)), `${JSON.stringify(a)} vs ${JSON.stringify(b)}`).toBe(sign(reference(a, b)));
    }
    // most pairs must be two different nonempty words, or the test checks little beyond the empty string
    expect(both).toBeGreaterThan(1000);
  });
});

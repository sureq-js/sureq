const rank = (unit: number): number => (unit >= 0xd800 && unit <= 0xdfff ? unit + 0x2000 : unit >= 0xe000 ? unit - 0x800 : unit);

/**
 * Compares two keys by code point, the order the store contract lists schedules in: the order of Postgres
 * `COLLATE "C"` and of UTF-8 bytes. JavaScript's `<` compares UTF-16 code units, which puts a character above U+FFFF
 * before one from U+E000 to U+FFFF; sort keys in your backend with this instead.
 *
 * @example rows.sort((a, b) => compareKeys(a.key, b.key))
 */
export function compareKeys(a: string, b: string): number {
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) {
    const x = a.charCodeAt(i);
    const y = b.charCodeAt(i);
    // keys are well formed, so where they differ inside a surrogate pair both hold one
    if (x !== y) return rank(x) - rank(y);
  }
  return a.length - b.length;
}

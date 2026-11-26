export function lintMigrations(files: { name: string; sql: string }[], opts: { major: boolean }): string[];
export function isMajor(version: string): boolean;

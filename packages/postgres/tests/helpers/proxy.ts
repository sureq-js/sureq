import { createConnection, createServer, type Server, type Socket } from 'node:net';

/**
 * A TCP proxy in front of the Postgres at `url`: `cut` drops every connection and stops accepting new ones; `freeze` keeps
 * them open but passes nothing on, either way, like a peer that has gone silent.
 */
export async function proxy(url: string): Promise<{ url: string; accepted: () => number; cut: () => Promise<void>; freeze: () => void; reopen: () => Promise<void>; end: () => Promise<void> }> {
  const target = new URL(url);
  const sockets = new Set<Socket>();
  const pairs: [Socket, Socket][] = [];
  let accepted = 0;
  let server: Server;
  let port = 0;
  const start = (): Promise<void> =>
    new Promise((resolve) => {
      server = createServer((inbound) => {
        accepted++;
        const outbound = createConnection(Number(target.port || 5432), target.hostname);
        sockets.add(inbound);
        sockets.add(outbound);
        inbound.on('error', () => {});
        outbound.on('error', () => {});
        inbound.on('close', () => outbound.destroy());
        outbound.on('close', () => inbound.destroy());
        inbound.pipe(outbound).pipe(inbound);
        pairs.push([inbound, outbound]);
      });
      server.listen(port, '127.0.0.1', () => {
        port = (server.address() as { port: number }).port;
        resolve();
      });
    });
  await start();
  const stop = (): Promise<void> =>
    new Promise((resolve) => {
      for (const s of sockets) s.destroy();
      sockets.clear();
      server.close(() => resolve());
    });
  const via = new URL(url);
  via.hostname = '127.0.0.1';
  via.port = String(port);
  const freeze = (): void => {
    for (const [inbound, outbound] of pairs) {
      inbound.unpipe(outbound);
      outbound.unpipe(inbound);
      inbound.pause();
      outbound.pause();
    }
  };
  return { url: via.toString(), accepted: () => accepted, cut: stop, freeze, reopen: start, end: stop };
}

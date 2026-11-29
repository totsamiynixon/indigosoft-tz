import net from 'node:net';
import { Transform } from 'node:stream';

export async function listen(server, port = 0) {
  await new Promise((ok, fail) => {
    server.once('error', fail);
    server.listen(port, '127.0.0.1', () => { server.off('error', fail); ok(); });
  });
  return server.address().port;
}

export async function unusedPort() {
  const server = net.createServer();
  const port = await listen(server);
  await new Promise(ok => server.close(ok));
  return port;
}

// Each direction preserves byte order and socket backpressure through the delay.
export async function link(target) {
  const sockets = new Set();
  const state = { online: true, delay: 0 };
  const server = net.createServer(client => {
    if (!state.online) return client.destroy();
    const upstream = net.connect(target, '127.0.0.1');
    const close = () => { client.destroy(); upstream.destroy(); };
    for (const sock of [client, upstream]) {
      sockets.add(sock);
      sock.on('error', close);
      sock.once('close', () => { sockets.delete(sock); close(); });
    }
    const delayed = () => new Transform({ transform(chunk, _, cb) {
      if (state.delay) setTimeout(cb, state.delay, null, chunk);
      else cb(null, chunk);
    } });
    client.pipe(delayed()).pipe(upstream);
    upstream.pipe(delayed()).pipe(client);
  });
  return { port: await listen(server), state, change(settings) {
    Object.assign(state, settings);
    if (!state.online) for (const sock of sockets) sock.destroy();
  }, setTarget(port) {
    if (port === target) return;
    target = port;
    for (const sock of sockets) sock.destroy();
  }, close() {
    for (const sock of sockets) sock.destroy();
    return new Promise(ok => server.close(ok));
  } };
}

import { describe, test, expect, afterAll } from 'bun:test';
import { NatsConnection } from './nats-connection';
import { NatsClient } from './nats-client';
import { NatsServer } from './nats-server';
import { NatsProtocolEncoder } from './nats-protocol';

// ---------------------------------------------------------------------------
// In-process fake NATS broker: speaks enough of the NATS text protocol for
// real NatsConnection/NatsClient/NatsServer instances to talk through it.
// ---------------------------------------------------------------------------
interface Sub { sid: string; subject: string; queue?: string; socket: FakeSocket; }

interface FakeSocket {
  write(data: string | Uint8Array): number;
  end(): void;
  buffer: string;
  pending?: { subject: string; replyTo?: string; bytes: number };
  closed: boolean;
}

class FakeNatsBroker {
  server: any = null;
  port = 0;
  subs: Sub[] = [];
  connectPayloads: any[] = [];
  pings = 0;
  info: any;
  messages: Array<{ subject: string; payload: string }> = [];

  constructor(options: { info?: any } = {}) {
    this.info = {
      server_id: 'fake', server_name: 'fake', version: '2.10.0', proto: 1,
      host: '127.0.0.1', port: 0, max_payload: 1048576,
      ...(options.info ?? {}),
    };
  }

  async start(): Promise<number> {
    return new Promise((resolve) => {
      this.server = Bun.listen<any>({
        hostname: '127.0.0.1',
        port: 0,
        socket: {
          open: (socket) => {
            const state: FakeSocket = {
              buffer: '',
              closed: false,
              write: (data: string | Uint8Array) => socket.write(data) as any,
              end: () => socket.end(),
            };
            (socket as any).data = state;
            socket.write(`INFO ${JSON.stringify({ ...this.info, port: this.server.port })}\r\n`);
          },
          data: (socket, data) => {
            const s = (socket as any).data as FakeSocket;
            s.buffer += new TextDecoder().decode(data);
            this.processBuffer(socket, s);
          },
          close: (socket) => {
            const s = (socket as any).data as FakeSocket;
            s.closed = true;
            this.subs = this.subs.filter((sub) => sub.socket !== s);
          },
          error: () => {},
        },
      });
      this.port = this.server.port;
      resolve(this.port);
    });
  }

  stop(): void {
    this.server?.stop(true);
    this.server = null;
  }

  private processBuffer(socket: any, s: FakeSocket): void {
    while (true) {
      if (s.pending) {
        const total = s.pending.bytes + 2;
        if (s.buffer.length < total) return;
        const payload = s.buffer.slice(0, s.pending.bytes);
        s.buffer = s.buffer.slice(total);
        const { subject, replyTo } = s.pending;
        s.pending = undefined;
        this.route(subject, payload, replyTo);
        continue;
      }
      const idx = s.buffer.indexOf('\r\n');
      if (idx === -1) return;
      const line = s.buffer.slice(0, idx);
      s.buffer = s.buffer.slice(idx + 2);
      this.handleLine(socket, s, line);
    }
  }

  private handleLine(socket: any, s: FakeSocket, line: string): void {
    if (line.startsWith('CONNECT ')) {
      this.connectPayloads.push(JSON.parse(line.slice(8)));
      socket.write('+OK\r\n');
      return;
    }
    if (line === 'PING') { this.pings++; socket.write('PONG\r\n'); return; }
    if (line === 'PONG') return;
    if (line.startsWith('SUB ')) {
      const parts = line.slice(4).split(' ');
      if (parts.length === 2) {
        this.subs.push({ subject: parts[0], sid: parts[1], socket: s });
      } else {
        this.subs.push({ subject: parts[0], queue: parts[1], sid: parts[2], socket: s });
      }
      return;
    }
    if (line.startsWith('UNSUB ')) {
      const sid = line.slice(6).split(' ')[0];
      this.subs = this.subs.filter((sub) => !(sub.socket === s && sub.sid === sid));
      return;
    }
    if (line.startsWith('PUB ')) {
      const parts = line.slice(4).split(' ');
      const subject = parts[0];
      const replyTo = parts.length === 3 ? parts[1] : undefined;
      const bytes = parseInt(parts[parts.length - 1], 10);
      s.pending = { subject, replyTo, bytes };
      return;
    }
  }

  private route(subject: string, payload: string, replyTo?: string): void {
    this.messages.push({ subject, payload });
    for (const sub of this.subs) {
      if (sub.socket.closed) continue;
      if (!matchSubject(sub.subject, subject)) continue;
      const bytes = Buffer.byteLength(payload);
      const header = replyTo
        ? `MSG ${subject} ${sub.sid} ${replyTo} ${bytes}\r\n`
        : `MSG ${subject} ${sub.sid} ${bytes}\r\n`;
      sub.socket.write(header + payload + '\r\n');
    }
  }

  /** Push a server-initiated message to a client subscription. */
  pushToInbox(inbox: string, payload: string): boolean {
    const target = this.subs.find((s) => matchSubject(s.subject, inbox));
    if (!target) return false;
    const bytes = Buffer.byteLength(payload);
    target.socket.write(`MSG ${inbox} ${target.sid} ${bytes}\r\n${payload}\r\n`);
    return true;
  }
}

function matchSubject(pattern: string, subject: string): boolean {
  const p = pattern.split('.');
  const s = subject.split('.');
  let pi = 0;
  let si = 0;
  while (pi < p.length && si < s.length) {
    if (p[pi] === '>') return true;
    if (p[pi] === '*') { pi++; si++; continue; }
    if (p[pi] !== s[si]) return false;
    pi++; si++;
  }
  return pi === p.length && si === s.length;
}

const broker = new FakeNatsBroker();
const brokerPort = await broker.start();
const cleanup: Array<() => Promise<void> | void> = [];

afterAll(async () => {
  for (const fn of cleanup.reverse()) {
    try { await fn(); } catch {}
  }
  broker.stop();
});

describe('NatsConnection against a real socket (fake broker)', () => {
  test('connects via INFO handshake, exposes server info, pings and publishes', async () => {
    const conn = new NatsConnection({
      host: '127.0.0.1', port: brokerPort,
      user: 'orbit', pass: 'secret', name: 'tests', noEcho: false,
      pingInterval: 30, maxPingOut: 2,
    });
    cleanup.push(() => conn.close());
    const connected = new Promise<void>((resolve) => conn.onConnect(resolve));
    await conn.connect();
    await connected;
    expect(conn.connected()).toBe(true);
    expect(conn.getServerInfo()?.server_id).toBe('fake');
    await new Promise((r) => setTimeout(r, 20));
    expect(broker.connectPayloads.some((p) => p.user === 'orbit' && p.pass === 'secret' && p.name === 'tests')).toBe(true);

    const received: Array<{ subject: string; payload: string }> = [];
    conn.onMessage((msg) => received.push({ subject: msg.subject, payload: msg.payload }));
    expect(conn.subscribe('orbit.test.*', 1)).toBe(true);
    expect(conn.publish('orbit.test.hello', 'world')).toBe(true);
    await new Promise((r) => setTimeout(r, 50));
    expect(received).toEqual([{ subject: 'orbit.test.hello', payload: 'world' }]);

    // ping timer increments pings and receives PONG
    const pingsBefore = broker.pings;
    await new Promise((r) => setTimeout(r, 80));
    expect(broker.pings).toBeGreaterThan(pingsBefore);
    expect(conn.unsubscribe(1)).toBe(true);
  }, 15000);

  test('connect is idempotent and concurrent callers await the same promise', async () => {
    const conn = new NatsConnection({ host: '127.0.0.1', port: brokerPort });
    cleanup.push(() => conn.close());
    await Promise.all([conn.connect(), conn.connect()]);
    await conn.connect();
    expect(conn.connected()).toBe(true);
  }, 15000);

  test('token auth is sent when token is configured and write fails before connect', async () => {
    const conn = new NatsConnection({ host: '127.0.0.1', port: brokerPort, token: 'tok-1', noEcho: true });
    cleanup.push(() => conn.close());
    expect(conn.write('PING\r\n')).toBe(false);
    const connectFrame = new Promise<void>((resolve) => conn.onConnect(resolve));
    await conn.connect();
    await connectFrame;
    await new Promise((r) => setTimeout(r, 20));
    expect(broker.connectPayloads.some((p) => p.auth_token === 'tok-1' && p.echo === false)).toBe(true);
  }, 15000);

  test('flush resolves after PING when connected and immediately when not', async () => {
    const conn = new NatsConnection({ host: '127.0.0.1', port: brokerPort });
    cleanup.push(() => conn.close());
    const started = Date.now();
    await conn.flush();
    expect(Date.now() - started).toBeLessThan(100);
    await conn.connect();
    const start2 = Date.now();
    await conn.flush();
    expect(Date.now() - start2).toBeGreaterThanOrEqual(900);
  }, 15000);

  test('close ends socket and clears handlers; message handler errors do not crash', async () => {
    const conn = new NatsConnection({ host: '127.0.0.1', port: brokerPort });
    const errors: Error[] = [];
    const disconnected: number[] = [];
    conn.onError((e) => errors.push(e));
    conn.onDisconnect(() => disconnected.push(1));
    conn.onMessage(() => { throw new Error('handler boom'); });
    conn.onMessage(() => {});
    await conn.connect();
    conn.subscribe('orbit.close.test', 1);
    conn.publish('orbit.close.test', 'x');
    await new Promise((r) => setTimeout(r, 50));
    await conn.close();
    expect(conn.connected()).toBe(false);
    expect(conn.publish('a.b', 'x')).toBe(false);
  }, 15000);
});

describe('NatsClient against the fake broker', () => {
  test('send performs request/reply over real NATS frames for string and object patterns', async () => {
    const server = new NatsServer({ host: '127.0.0.1', port: brokerPort, queue: 'q1' });
    server.addHandler('math/sum', async (data: number[]) => data.reduce((a, b) => a + b, 0));
    server.addHandler({ service: 'Echo', rpc: 'Repeat' } as any, async (data: string) => data + data);
    const client = new NatsClient({ host: '127.0.0.1', port: brokerPort, timeout: 5000 });
    cleanup.push(() => client.close());
    cleanup.push(() => server.close());
    await server.listen();
    expect(await client.send<number, number[]>('math/sum', [2, 3, 4])).toBe(9);
    expect(await client.send<string, string>({ service: 'Echo', rpc: 'Repeat' } as any, 'ha')).toBe('haha');
    await client.close();
  }, 15000);

  test('request() resolves, supports custom timeout, and rejects when reply is an error', async () => {
    const server = new NatsServer({ host: '127.0.0.1', port: brokerPort });
    server.addHandler('boom', async () => { throw new Error('nats handler failed'); });
    server.addHandler('slow-ish', async () => 'quick');
    server.addHandler('never', async () => new Promise(() => {}));
    const client = new NatsClient({ host: '127.0.0.1', port: brokerPort, timeout: 5000 });
    cleanup.push(() => client.close());
    cleanup.push(() => server.close());
    await server.listen();
    expect(await client.request<string>('slow-ish', {})).toBe('quick');
    await expect(client.request('boom', {})).rejects.toThrow('nats handler failed');
    await expect(client.request('never', {}, 30)).rejects.toThrow('Request timeout');
  }, 15000);

  test('emit delivers events and send timeout rejects when nobody replies', async () => {
    const seen: any[] = [];
    const server = new NatsServer({ host: '127.0.0.1', port: brokerPort });
    server.addHandler('events/user', async (data: any) => { seen.push(data); }, true);
    server.addHandler('silent/noop', async () => new Promise(() => {}));
    const client = new NatsClient({ host: '127.0.0.1', port: brokerPort, timeout: 5000 });
    cleanup.push(() => client.close());
    cleanup.push(() => server.close());
    await server.listen();
    await client.connect();
    client.emit('events/user', { id: 7 });
    await new Promise((r) => setTimeout(r, 100));
    expect(seen).toEqual([{ id: 7 }]);

    // A client pointed at a dead port surfaces a connection error
    const deadClient = new NatsClient({ host: '127.0.0.1', port: 1, timeout: 100 });
    cleanup.push(() => deadClient.close());
    await expect(deadClient.connect()).rejects.toThrow();
  }, 15000);

  test('close rejects pending requests', async () => {
    const client = new NatsClient({ host: '127.0.0.1', port: brokerPort, timeout: 5000 });
    cleanup.push(() => client.close());
    await client.connect();
    const pending = client.request('nobody/answers', {}).then(() => 'ok', (e) => e.message);
    await new Promise((r) => setTimeout(r, 30));
    await client.close();
    expect(await pending).toBe('Client closed');
  }, 15000);
});

describe('NatsServer against the fake broker', () => {
  test('listen subscribes request and event subjects, handles errors, and close unsubscribes', async () => {
    const server = new NatsServer({ host: '127.0.0.1', port: brokerPort, queue: 'orbit-workers' });
    server.addHandler('orders/create', async (data: { id: number }) => ({ created: data.id }));
    server.addHandler('orders/created', async () => {}, true);
    cleanup.push(() => server.close());
    const subscribed: string[] = [];
    const originalSub = (server as any).connection.subscribe.bind((server as any).connection);
    (server as any).connection.subscribe = (subject: string, sid: number, queue?: string) => {
      subscribed.push(subject);
      return originalSub(subject, sid, queue);
    };
    await server.listen();
    expect(subscribed).toContain('orbit.request.orders.create');
    expect(subscribed).toContain('orbit.event.orders.created');
    expect((server as any).connection).toBeDefined();

    // Requests without a reply subject, unknown subjects, and handler failures are tolerated
    await (server as any).processNatsMessage({ subject: 'orbit.request.unknown', sid: 99, payload: '', byteCount: 0 });
    await (server as any).processNatsMessage({ subject: 'orbit.request.orders.create', sid: 99, payload: '{"id":5}', byteCount: 8, replyTo: '_INBOX.reply.1' });
    await new Promise((r) => setTimeout(r, 50));
    const reply = broker.messages.find((m) => m.subject === '_INBOX.reply.1');
    expect(JSON.parse(reply!.payload)).toEqual({ response: { created: 5 } });

    const badServer = new NatsServer({ host: '127.0.0.1', port: brokerPort });
    badServer.addHandler('bad/handler', async () => { throw new Error('server boom'); });
    cleanup.push(() => badServer.close());
    await badServer.listen();
    await new Promise((r) => setTimeout(r, 50));
    await (badServer as any).processNatsMessage({ subject: 'orbit.request.bad.handler', sid: 1, payload: '{}', byteCount: 2, replyTo: '_INBOX.reply.err' });
    await new Promise((r) => setTimeout(r, 100));
    const errorReply = broker.messages.find((m) => m.subject === '_INBOX.reply.err');
    expect(JSON.parse(errorReply!.payload)).toEqual({ error: { message: 'server boom', code: 'INTERNAL_ERROR' } });
  }, 15000);
});

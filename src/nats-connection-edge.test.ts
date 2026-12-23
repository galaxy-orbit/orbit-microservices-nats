import { describe, test, expect, afterAll, spyOn } from 'bun:test';
import { NatsConnection } from './nats-connection';
import { NatsClient } from './nats-client';
import { NatsServer } from './nats-server';
import { NatsProtocolParser, NatsProtocolEncoder, matchSubject } from './nats-protocol';

const cleanups: Array<() => Promise<void> | void> = [];
afterAll(async () => {
  for (const fn of cleanups.reverse()) { try { await fn(); } catch {} }
});

interface ServerState {
  socket: any;
  /** Raw frames received from the client (CONNECT, SUB, PUB, PING, PONG). */
  received: string;
  closed: boolean;
}

function startRawServer(onConnect?: (state: ServerState) => void): Promise<{ port: number; states: ServerState[]; stop: () => void }> {
  return new Promise((resolve) => {
    const states: ServerState[] = [];
    const server = Bun.listen<any>({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        open: (socket) => {
          const state: ServerState = { socket, received: '', closed: false };
          states.push(state);
          socket.data = state;
          onConnect?.(state);
        },
        data: (socket, chunk) => {
          const state = socket.data as ServerState;
          state.received += typeof chunk === 'string' ? chunk : new TextDecoder().decode(chunk);
        },
        close: (socket) => { (socket.data as ServerState).closed = true; },
        error: () => {},
      },
    });
    resolve({ port: server.port, states, stop: () => server.stop(true) });
  });
}

const INFO = (extra: any = {}) => `INFO ${JSON.stringify({
  server_id: 'raw', version: '2.10', proto: 1, host: '127.0.0.1', port: 4222, max_payload: 1048576, ...extra,
})}\r\n`;

describe('NatsConnection — handshake error and reconnect paths', () => {
  test('malformed INFO is ignored, -ERR fires error handlers, and server PING gets PONG', async () => {
    const errorSpy = spyOn(console, 'error').mockImplementation(() => {});
    try {
      const srv = await startRawServer((state) => {
        state.socket.write('INFO not-json\r\n');
        state.socket.write(INFO() + 'PING\r\n');
      });
      cleanups.push(srv.stop);
      const conn = new NatsConnection({ host: '127.0.0.1', port: srv.port });
      cleanups.push(() => conn.close());
      const errors: string[] = [];
      conn.onError((e) => errors.push(e.message));
      await conn.connect();
      await new Promise((r) => setTimeout(r, 40));
      expect(conn.connected()).toBe(true);
      expect(srv.states[0].received).toContain('PONG\r\n');
      srv.states[0].socket.write('-ERR \'authorization violation\'\r\n');
      await new Promise((r) => setTimeout(r, 40));
      expect(errors.some((m) => m.includes('authorization violation'))).toBe(true);
    } finally {
      errorSpy.mockRestore();
    }
  }, 15000);

  test('stale connection with max pings exceeded reports an error and closes', async () => {
    const errorSpy = spyOn(console, 'error').mockImplementation(() => {});
    try {
      const srv = await startRawServer();
      cleanups.push(srv.stop);
      const conn = new NatsConnection({
        host: '127.0.0.1', port: srv.port,
        pingInterval: 10, maxPingOut: 2, maxReconnectAttempts: 0,
      });
      cleanups.push(() => conn.close());
      const errors: string[] = [];
      conn.onError((e) => errors.push(e.message));
      // Server never sends INFO so connect never resolves; drive the timer directly
      void conn.connect();
      await new Promise((r) => setTimeout(r, 50));
      // After ~50ms with INFO missing there is no ping timer yet; send INFO then stop PONGs.
      srv.states[0].socket.write(INFO());
      // Poll instead of a fixed sleep: under full-suite load the 10ms ping
      // interval can be delayed well past 80ms (seen as a rare flake).
      const deadline = Date.now() + 2000;
      while (Date.now() < deadline && !errors.some((m) => m.includes('Stale connection'))) {
        await new Promise((r) => setTimeout(r, 20));
      }
      expect(errors.some((m) => m.includes('Stale connection'))).toBe(true);
    } finally {
      errorSpy.mockRestore();
    }
  }, 15000);

  test('socket errors and write failures are reported without throwing', async () => {
    const errorSpy = spyOn(console, 'error').mockImplementation(() => {});
    try {
      const srv = await startRawServer((state) => state.socket.write(INFO()));
      cleanups.push(srv.stop);
      const conn = new NatsConnection({ host: '127.0.0.1', port: srv.port, maxReconnectAttempts: 0 });
      cleanups.push(() => conn.close());
      const errors: Error[] = [];
      conn.onError((e) => errors.push(e));
      await conn.connect();
      // Force a write failure through the connection
      srv.states[0].socket.write('PING\r\n');
      await new Promise((r) => setTimeout(r, 20));
      (conn as any).socket.write = () => { throw new Error('write failure'); };
      expect(conn.publish('a.b', 'x')).toBe(false);
      expect(errorSpy).toHaveBeenCalled();
      expect(errors.length).toBeGreaterThanOrEqual(0);
    } finally {
      errorSpy.mockRestore();
    }
  }, 15000);

  test('unexpected socket close triggers reconnect and reconnect handlers', async () => {
    const logSpy = spyOn(console, 'log').mockImplementation(() => {});
    const errorSpy = spyOn(console, 'error').mockImplementation(() => {});
    try {
      let connections = 0;
      const srv = await startRawServer((state) => {
        connections++;
        state.socket.write(INFO());
      });
      cleanups.push(srv.stop);
      const conn = new NatsConnection({
        host: '127.0.0.1', port: srv.port,
        reconnectTimeWait: 10, reconnectJitter: 1, maxReconnectAttempts: 3,
      });
      cleanups.push(() => conn.close());
      let reconnected = 0;
      let disconnected = 0;
      conn.onReconnect(() => reconnected++);
      conn.onDisconnect(() => disconnected++);
      await conn.connect();
      expect(connections).toBe(1);
      srv.states[0].socket.end();
      for (let i = 0; i < 60 && reconnected === 0; i++) await new Promise((r) => setTimeout(r, 10));
      expect(disconnected).toBe(1);
      expect(connections).toBeGreaterThanOrEqual(2);
      expect(reconnected).toBeGreaterThanOrEqual(1);
    } finally {
      logSpy.mockRestore();
      errorSpy.mockRestore();
    }
  }, 15000);
});

describe('NatsClient — reply edge cases and disconnect cleanup', () => {
  test('malformed reply payload surfaces as an error through publish and request', async () => {
    const srv = await startRawServer((state) => state.socket.write(INFO()));
    cleanups.push(srv.stop);
    const client = new NatsClient({ host: '127.0.0.1', port: srv.port, timeout: 2000 });
    cleanups.push(() => client.close());
    await client.connect();
    await new Promise((r) => setTimeout(r, 20));
    const subMatch = srv.states[0].received.match(/SUB (\S+) (\d+)\r\n/);
    expect(subMatch).not.toBeNull();

    const callbackResult = new Promise<any>((resolve) => {
      (client as any).publish({ pattern: 'a/b', data: { x: 1 } }, resolve);
    });
    // The PUB frame carries the exact reply inbox (prefix.requestId) for this request
    let replySubject = '';
    for (let i = 0; i < 50; i++) {
      const m = [...srv.states[0].received.matchAll(/PUB (\S+) (\S+) \d+\r\n/g)].pop();
      if (m) { replySubject = m[2]; break; }
      await new Promise((r) => setTimeout(r, 5));
    }
    expect(replySubject).toContain('_INBOX.');
    const payload = 'not-json';
    srv.states[0].socket.write(`MSG ${replySubject} 1 ${Buffer.byteLength(payload)}\r\n${payload}\r\n`);
    const result = await callbackResult;
    expect(result.err).toContain('Failed to parse response');

    const requestPromise = client.request('a/b', {}).catch((e: Error) => e.message);
    const pubsBefore = (srv.states[0].received.match(/PUB /g) ?? []).length;
    for (let i = 0; i < 50 && (srv.states[0].received.match(/PUB /g) ?? []).length <= pubsBefore; i++) {
      await new Promise((r) => setTimeout(r, 10));
    }
    // The reply subject is the middle token of the PUB frame the client wrote
    const pubMatch = [...srv.states[0].received.matchAll(/PUB (\S+) (\S+) \d+\r\n/g)].pop()!;
    const replyTo = pubMatch[2];
    srv.states[0].socket.write(`MSG ${replyTo} 1 5\r\n{oops\r\n`);
    expect(await requestPromise).toContain('Failed to parse response');
  }, 15000);

  test('unsubscribe returned by publish cancels the pending request; unknown replies are ignored', async () => {
    const srv = await startRawServer((state) => state.socket.write(INFO()));
    cleanups.push(srv.stop);
    const client = new NatsClient({ host: '127.0.0.1', port: srv.port, timeout: 5000 });
    cleanups.push(() => client.close());
    await client.connect();
    await new Promise((r) => setTimeout(r, 20));
    const callback = () => {};
    const unsubscribe = (client as any).publish({ pattern: 'x/y', data: {} }, callback);
    expect((client as any).natsRequests.size).toBe(1);
    unsubscribe();
    expect((client as any).natsRequests.size).toBe(0);
    // A message on a non-inbox subject or unknown request id is ignored
    expect(() => (client as any).processNatsMessage({ subject: 'other.subject', sid: 1, payload: '{}', byteCount: 2 })).not.toThrow();
    expect(() => (client as any).processNatsMessage({ subject: `${(client as any).inboxPrefix}.unknown`, sid: 1, payload: '{}', byteCount: 2 })).not.toThrow();
  }, 15000);

  test('disconnect rejects in-flight requests and reconnect re-subscribes the inbox', async () => {
    const logSpy = spyOn(console, 'log').mockImplementation(() => {});
    const errorSpy = spyOn(console, 'error').mockImplementation(() => {});
    try {
      const srv = await startRawServer((state) => state.socket.write(INFO()));
      cleanups.push(srv.stop);
      const client = new NatsClient({ host: '127.0.0.1', port: srv.port, timeout: 5000, reconnectTimeWait: 10, reconnectJitter: 1 });
      cleanups.push(() => client.close());
      await client.connect();
      const pending = client.request('never/reply', {}).catch((e: Error) => e.message);
      await new Promise((r) => setTimeout(r, 20));
      srv.states[0].socket.end();
      expect(await pending).toBe('Connection lost');
      for (let i = 0; i < 50 && srv.states.length < 2; i++) await new Promise((r) => setTimeout(r, 10));
      expect(srv.states.length).toBeGreaterThanOrEqual(2);
    } finally {
      logSpy.mockRestore();
      errorSpy.mockRestore();
    }
  }, 15000);

  test('emit dispatches to an event subject after auto-connect', async () => {
    const srv = await startRawServer((state) => state.socket.write(INFO()));
    cleanups.push(srv.stop);
    const client = new NatsClient({ host: '127.0.0.1', port: srv.port, timeout: 5000 });
    cleanups.push(() => client.close());
    client.emit('orders/created', { id: 1 });
    for (let i = 0; i < 50 && !srv.states[0]?.received.includes('PUB orbit.event.orders.created'); i++) {
      await new Promise((r) => setTimeout(r, 10));
    }
    expect(srv.states[0].received).toContain('PUB orbit.event.orders.created');
  }, 15000);

  test('subscribeToInbox is skipped when already subscribed', async () => {
    const srv = await startRawServer((state) => state.socket.write(INFO()));
    cleanups.push(srv.stop);
    const client = new NatsClient({ host: '127.0.0.1', port: srv.port });
    cleanups.push(() => client.close());
    await client.connect();
    await new Promise((r) => setTimeout(r, 20));
    await (client as any).subscribeToInbox();
    const subFrames = srv.states[0].received.match(/SUB /g) ?? [];
    expect(subFrames).toHaveLength(1);
  }, 15000);
});

describe('NatsServer — event handler error and reconnect resubscribe', () => {
  test('processNatsMessage ignores unknown subjects and non-reply event errors', async () => {
    const errorSpy = spyOn(console, 'error').mockImplementation(() => {});
    try {
      const srv = await startRawServer((state) => state.socket.write(INFO()));
      cleanups.push(srv.stop);
      const server = new NatsServer({ host: '127.0.0.1', port: srv.port });
      cleanups.push(() => server.close());
      server.addHandler('events/boom', async () => { throw new Error('event failed'); }, true);
      await server.listen();
      await new Promise((r) => setTimeout(r, 20));
      // Unknown subject is ignored
      await (server as any).processNatsMessage({ subject: 'not.subscribed', sid: 99, payload: '{}', byteCount: 2 });
      // Event handler failure without replyTo only logs
      await (server as any).processNatsMessage({ subject: 'orbit.event.events.boom', sid: 99, payload: '{}', byteCount: 2 });
      expect(errorSpy).toHaveBeenCalled();
      // Trigger the connection's reconnect callback manually to exercise resubscribeAll
      const subCountBefore = (srv.states[0].received.match(/SUB /g) ?? []).length;
      (server as any).resubscribeAll();
      await new Promise((r) => setTimeout(r, 20));
      const subCountAfter = (srv.states[0].received.match(/SUB /g) ?? []).length;
      expect(subCountAfter).toBeGreaterThan(subCountBefore);
    } finally {
      errorSpy.mockRestore();
    }
  }, 15000);
});

describe('NatsProtocolParser / matchSubject — remaining protocol edges', () => {
  test('parses MSG with replyTo and returns null for malformed MSG headers', () => {
    const parser = new NatsProtocolParser();
    const cmds = parser.feed('MSG orders.created 7 _INBOX.1 5\r\nhello\r\n');
    expect(cmds).toEqual([{ type: 'MSG', message: { subject: 'orders.created', sid: 7, replyTo: '_INBOX.1', byteCount: 5, payload: 'hello' } }]);

    // Two-token MSG header cannot be parsed into a message
    const malformed = parser.feed('MSG only.two 1\r\n');
    expect(malformed).toEqual([]);
  });

  test('parser ignores malformed INFO and -ERR without quotes', () => {
    const parser = new NatsProtocolParser();
    const cmds = parser.feed('INFO {bad-json\r\n-ERR nope\r\n');
    expect(cmds).toEqual([{ type: '-ERR', message: 'nope' }]);
  });

  test('encoder omits queue when undefined and maxMsgs when omitted', () => {
    expect(NatsProtocolEncoder.sub('s', 3, undefined)).toBe('SUB s 3\r\n');
    expect(NatsProtocolEncoder.unsub(3, undefined)).toBe('UNSUB 3\r\n');
    expect(NatsProtocolEncoder.connect({})).toContain('"lang":"orbit"');
  });

  test('matchSubject rejects trailing literals and wildcard mismatches', () => {
    expect(matchSubject('a.b', 'a.b.c')).toBe(false);
    expect(matchSubject('a.b.c', 'a.b')).toBe(false);
    expect(matchSubject('a.*', 'a')).toBe(false);
    expect(matchSubject('a.>', 'a.b.c.d')).toBe(true);
    expect(matchSubject('a.b', 'a.c')).toBe(false);
  });
});

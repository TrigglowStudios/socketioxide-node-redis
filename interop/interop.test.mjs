// Two Socket.IO servers of Node.js and two of Rust share their rooms through Redis. Each has a client in each namespace.
// Needs a Redis (REDIS_URL) and `cargo build --examples`.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import path from 'node:path';
import { createInterface } from 'node:readline';
import { after, before, beforeEach, describe, test } from 'node:test';
import { createAdapter } from '@socket.io/redis-adapter';
import { Redis } from 'ioredis';
import { Server } from 'socket.io';
import { io as connect } from 'socket.io-client';

const url = process.env.REDIS_URL ?? 'redis://127.0.0.1:6379';
const bin = process.env.SERVER_BIN ?? path.resolve(import.meta.dirname, '../target/debug/examples/server');
const NAMES = ['node1', 'node2', 'rust1', 'rust2'];
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const sorted = (list) => [...list].sort();
const closers = [];
const servers = {};
const ports = {};
const clients = {};
let got = [];

async function startNode(name) {
  const pub = new Redis(url);
  const sub = pub.duplicate();
  await Promise.all([pub, sub].map((c) => new Promise((r) => c.once('ready', r))));
  // Each one answers in a different way.
  const server = new Server(0, { adapter: createAdapter(pub, sub, { publishOnSpecificResponseChannel: name === 'node2', requestsTimeout: 1000 }) });
  closers.push(() => (server.close(), pub.disconnect(), sub.disconnect()));
  for (const nsp of ['/', '/admin']) {
    server.of(nsp).on('connection', (socket) => {
      socket.join(socket.handshake.auth.rooms);
      socket.data = socket.handshake.auth.data;
      socket.on('order', async ({ what, rooms = [], except = [], these = [], volatile, wait = 1000 }, data, ack) => {
        let to = server.of(nsp);
        if (volatile) to = to.volatile;
        if (rooms.length) to = to.to(rooms);
        if (except.length) to = to.except(except);
        if (what === 'emit') to.emit('hi', data);
        else if (what === 'count') for (let i = 0; i < data; i++) to.emit('hi', i);
        else if (what === 'emit from me') socket.to(rooms).emit('hi', data);
        else if (what === 'ask') return ack(await to.timeout(wait).emitWithAck('question', data).catch((err) => err.responses));
        else if (what === 'join') to.socketsJoin(these);
        else if (what === 'leave') to.socketsLeave(these);
        else if (what === 'disconnect') to.disconnectSockets();
        else if (what === 'rooms') return ack([...(await server.of(nsp).adapter.allRooms())]);
        else if (what === 'sockets') return ack((await to.fetchSockets()).map((s) => [s.id, [...s.rooms], s.data]));
        ack(null);
      });
    });
  }
  servers[name] = server;
  return server.httpServer.address().port;
}

async function startRust() {
  const child = spawn(bin, ['0', url], { stdio: ['ignore', 'pipe', process.env.SHOW ? 'inherit' : 'ignore'] });
  closers.push(() => child.kill());
  for await (const line of createInterface(child.stdout)) return Number(line);
  throw new Error('the server of Rust did not start');
}

async function enter(name, nsp = '/', more = {}) {
  const auth = { rooms: ['all', name, name.slice(0, 4)], data: { name, n: 1.5, list: [null, 'ñ'] }, ...more };
  const socket = connect(`http://127.0.0.1:${ports[name]}${nsp}`, { auth, transports: ['websocket'], forceNew: true, reconnection: false });
  closers.push(() => socket.close());
  const who = more.as ?? (nsp === '/' ? name : `${nsp}:${name}`);
  socket.onAny((event, ...args) => event !== 'question' && got.push([who, event, ...args]));
  socket.on('disconnect', (reason) => got.push([who, 'disconnect', reason]));
  socket.on('question', (data, ack) => {
    if (data.quiet !== name) ack({ from: name, data });
  });
  await new Promise((r, no) => (socket.on('connect', r), socket.on('connect_error', no)));
  return (clients[who] = socket);
}

before(async () => {
  for (const name of NAMES) ports[name] = name.startsWith('node') ? await startNode(name) : await startRust();
  for (const name of NAMES) for (const nsp of ['/', '/admin']) await enter(name, nsp);
  await sleep(300);
});
beforeEach(() => void (got = []));
after(() => closers.reverse().forEach((close) => close()));

const tell = async (who, order, ...data) => {
  const answer = await clients[who].timeout(5000).emitWithAck('order', order, data[0] ?? null);
  assert.equal(answer?.error, undefined);
  await sleep(200);
  return answer;
};
/** Who got it, once each and as it was sent. */
const heard = (payload) => {
  for (const [, event, ...args] of got) assert.deepEqual([event, args], ['hi', [payload]]);
  return got.map(([who]) => who).sort();
};
const payload = { text: 'ñ 🎉', n: 1.5, big: 9007199254740991, negative: -3, tiny: 1e-7, list: [null, true, { a: [] }], '': {}, z: 1, a: 2 };

for (const from of ['node1', 'rust1']) {
  const id = (name) => clients[name].id;
  describe(`from ${from}`, () => {
    const emit = async (order, data = payload) => (await tell(from, { what: 'emit', ...order }, data), heard(data));

    test('to a room', async () => {
      for (const name of NAMES) assert.deepEqual(await emit({ rooms: [name] }).finally(() => (got = [])), [name]);
    });
    test('to several rooms, once each', async () => assert.deepEqual(await emit({ rooms: ['all', 'node', 'rust2'] }), NAMES));
    test('to everyone, only in its namespace', async () => {
      assert.deepEqual(await emit({}), NAMES);
      got = [];
      await tell(`/admin:${from}`, { what: 'emit' }, payload);
      assert.deepEqual(heard(payload), NAMES.map((name) => `/admin:${name}`));
    });
    test('except some rooms', async () => assert.deepEqual(await emit({ except: ['rust', 'node2'] }), ['node1']));
    test('to a room where nobody is', async () => assert.deepEqual(await emit({ rooms: ['nobody'] }), []));
    test('that can get lost', async () => assert.deepEqual(await emit({ volatile: true, rooms: ['all'] }), NAMES));
    test('to one by its id', async () => {
      for (const name of NAMES) assert.deepEqual(await emit({ rooms: [id(name)] }).finally(() => (got = [])), [name]);
    });
    test('except one by its id', async () => {
      for (const name of NAMES) assert.deepEqual(await emit({ except: [id(name)] }).finally(() => (got = [])), NAMES.filter((n) => n !== name));
    });
    test('to the rest', async () => {
      await tell(from, { what: 'emit from me', rooms: ['all'] }, payload);
      assert.deepEqual(heard(payload), NAMES.filter((n) => n !== from));
    });
    test('the order is kept', async () => {
      await tell(from, { what: 'count', rooms: ['all'] }, 200);
      await sleep(300);
      for (const name of NAMES) {
        assert.deepEqual(got.filter(([who]) => who === name).map((x) => x[2]), Array.from({ length: 200 }, (_, i) => i));
      }
    });
    test('gets the answers of all', async () => {
      const answers = await tell(from, { what: 'ask', rooms: ['all'] }, { q: 'ñ' });
      assert.deepEqual(answers.sort((a, b) => (a.from < b.from ? -1 : 1)), NAMES.map((name) => ({ from: name, data: { q: 'ñ' } })));
    });
    test("doesn't wait forever for one that says nothing", async () => {
      const answers = await tell(from, { what: 'ask', rooms: ['all'], wait: 400 }, { quiet: from.startsWith('node') ? 'rust1' : 'node1' });
      assert.equal(answers.filter((a) => a !== 'nothing').length, 3);
    });
    test('finds the sockets, their rooms and their data', async () => {
      const found = await tell(from, { what: 'sockets', rooms: ['all'] });
      assert.deepEqual(sorted(found.map(([, , data]) => data.name)), NAMES);
      for (const [socket, rooms, data] of found) {
        assert.deepEqual([socket, sorted(rooms), data], [id(data.name), sorted([id(data.name), 'all', data.name, data.name.slice(0, 4)]), { name: data.name, n: 1.5, list: [null, 'ñ'] }]);
      }
      assert.deepEqual((await tell(from, { what: 'sockets', rooms: ['rust2', 'node2'] })).map(([, , data]) => data.name).sort(), ['node2', 'rust2']);
      assert.equal((await tell(from, { what: 'sockets' })).length, 4);
    });
    test('knows the rooms of all', async () => {
      const rooms = await tell(from, { what: 'rooms' });
      for (const room of ['all', 'node', 'rust', ...NAMES]) assert.ok(rooms.includes(room), room);
      assert.equal(new Set(rooms).size, rooms.length);
    });
    test('takes others in and out of rooms', async () => {
      await tell(from, { what: 'join', rooms: ['node2', 'rust2'], these: ['new', 'newer'] });
      assert.deepEqual(await emit({ rooms: ['new'] }), ['node2', 'rust2']);
      await tell(from, { what: 'leave', rooms: [id('rust2')], these: ['new'] });
      got = [];
      assert.deepEqual(await emit({ rooms: ['new'] }), ['node2']);
      got = [];
      assert.deepEqual(await emit({ rooms: ['newer'] }), ['node2', 'rust2']);
      await tell(from, { what: 'leave', these: ['new', 'newer'] });
      got = [];
      assert.deepEqual(await emit({ rooms: ['new', 'newer'] }), []);
    });
    test('disconnects others', async () => {
      for (const name of ['node2', 'rust2']) await enter(name, '/', { as: `guest of ${name}`, rooms: ['guests'] });
      await tell(from, { what: 'disconnect', rooms: ['guests'] });
      assert.deepEqual(sorted(got.map((x) => x.join(', '))), ['guest of node2, disconnect, io server disconnect', 'guest of rust2, disconnect, io server disconnect']);
    });
  });
}

describe('what JSON does not have', () => {
  const blob = { deep: [Buffer.from([1, 2, 255])], more: Buffer.from('ñ'), fake: { _placeholder: true, num: 0 } };
  test('binary data from Node', async () => {
    servers.node1.to(['rust1', 'node2']).emit('hi', { b: blob.deep, more: blob.more });
    await sleep(200);
    assert.deepEqual(sorted(got.map(([who]) => who)), ['node2', 'rust1']);
    for (const [, , data] of got) assert.deepEqual([Buffer.from(data.b[0]), Buffer.from(data.more)], [blob.deep[0], blob.more]);
  });
  test('binary data from Rust', async () => {
    clients.rust1.emit('blob', { b: blob.deep, more: blob.more });
    await sleep(200);
    assert.deepEqual(sorted(got.map(([who]) => who)), ['node1', 'node2', 'rust2']);
    for (const [, , data] of got) assert.deepEqual([Buffer.from(data.b[0]), Buffer.from(data.more)], [blob.deep[0], blob.more]);
  });
  test('dates, nothing at all, several arguments and none', async () => {
    const dates = [new Date(0), new Date(1767225599250), new Date(-1), new Date('2600-01-01')];
    servers.node1.to(['rust1', 'node2']).emit('hi', dates, { gone: undefined, list: [undefined] }, 'last');
    servers.node1.to(['rust1', 'node2']).emit('alone');
    await sleep(200);
    const of = (name) => got.filter(([who]) => who === name).map((x) => x.slice(1));
    assert.deepEqual(of('rust1'), [['hi', dates.map((d) => d.toISOString()), { list: [null] }, 'last'], ['alone']]);
    assert.deepEqual(of('rust1'), of('node2'));
  });
  test('a room that is a number', async () => {
    servers.node1.socketsJoin(42);
    await sleep(200);
    servers.node1.to(42).emit('hi', 1);
    await sleep(200);
    assert.deepEqual(heard(1), NAMES);
  });
});

test('comes back by itself when Redis drops the connections', async () => {
  const redis = new Redis(url);
  await redis.client('KILL', 'TYPE', 'pubsub');
  await redis.client('KILL', 'TYPE', 'normal');
  await sleep(1500);
  redis.disconnect();
  await tell('rust1', { what: 'emit', rooms: ['all'] }, payload);
  assert.deepEqual(heard(payload), NAMES);
  got = [];
  await tell('node1', { what: 'emit', rooms: ['all'] }, payload);
  assert.deepEqual(heard(payload), NAMES);
  for (const from of ['node1', 'rust1']) {
    const found = await tell(from, { what: 'sockets', rooms: ['all'] });
    assert.deepEqual(sorted(found.map(([, , data]) => data.name)), NAMES, from);
  }
});

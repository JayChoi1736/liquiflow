// Runs the viewer's embedded script against a minimal DOM and fake network.
// Run: node --test internal/server/viewer.test.cjs   (Node.js 20+)
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

const html = fs.readFileSync(path.join(__dirname, 'web', 'index.html'), 'utf8');
const script = html.match(/<script>([\s\S]*?)<\/script>/)?.[1];

class Element {
  constructor() { this.children = []; this.textContent = ''; }
  appendChild(child) { this.children.push(child); }
  prepend(child) { this.children.unshift(child); }
  replaceChildren(...children) { this.children = children; }
}
const dom = () => Object.fromEntries(['asks', 'bids', 'trades', 'spread', 'sym', 'status'].map((id) => [id, new Element()]));
const documentFor = (elements) => ({getElementById: (id) => elements[id], createElement: () => new Element()});

test('viewer states the display price unit', () => {
  assert.match(html, /1 tick = 0\.01/);
  assert.match(html, /not an exchange tick size/);
});

test('integer ticks render as 1 tick = 0.01', () => {
  const elements = dom();
  assert.ok(script, 'embedded viewer script');
  const viewer = vm.runInNewContext(`${script}\n({renderDepth, addTrade})`, {
    document: documentFor(elements),
    setInterval: () => {},
    fetch: () => new Promise(() => {}),
    Date, AbortController,
  });
  viewer.renderDepth({ bids: [[15008, 150, 3]], asks: [[15009, 200, 1]] });
  viewer.addTrade({ ts: 1e9, px: 14999, qty: 100, aggressor: 'sell' });
  const price = (rowEl) => rowEl.children.at(-1).textContent;
  assert.equal(price(elements.bids.children[0]), '150.08');
  assert.equal(price(elements.asks.children[0]), '150.09');
  assert.equal(elements.spread.textContent, 'spread 0.01');
  assert.equal(price(elements.trades.children[0]), '149.99');
});

const flush = () => new Promise(setImmediate);
const filter = (sym = 'A') => `symbols=${sym}&types=hello,depth,trade`;
const cursorQuery = (epoch, after) => `${filter()}&epoch=${epoch}&after=${after}`;

function recoveryViewer() {
  const elements = dom(), sockets = [], requests = [], timers = new Map();
  let now = 0, timerID = 0;
  class Socket {
    constructor(url) { this.url = url; this.readyState = 0; sockets.push(this); }
    open() { this.readyState = 1; this.onopen(); }
    close(code = 1000) { this.readyState = 3; this.onclose({code}); }
    event(raw) { this.onmessage({data: raw}); }
  }
  class Clock extends Date { static now() { return now; } }
  vm.runInNewContext(script, {
    document: documentFor(elements),
    Option: class { constructor(text, value) { Object.assign(this, {text, value}); } },
    location: {protocol: 'https:', host: 'gateway.test'}, WebSocket: Socket,
    AbortController, Date: Clock, Math: Object.assign(Object.create(Math), {random: () => 0.25}),
    fetch: (url, options) => new Promise((resolve, reject) => requests.push({url, options, resolve, reject})),
    setInterval: () => {},
    setTimeout: (fn, ms) => { timers.set(++timerID, {fn, ms}); return timerID; },
    clearTimeout: (id) => timers.delete(id),
  });
  function request(url) {
    const req = requests.shift();
    assert.equal(req?.url, url);
    assert.equal(req.options.credentials, 'omit');
    return req;
  }
  async function respond(url, status, body) {
    request(url).resolve({status, ok: status === 200, json: async () => body});
    await flush();
  }
  async function tick(ms) {
    assert.equal(timers.size, 1);
    const [id, timer] = timers.entries().next().value;
    assert.equal(timer.ms, ms);
    timers.delete(id);
    now += ms;
    timer.fn();
    await flush();
  }
  function socket(query) {
    const ws = sockets.at(-1);
    assert.equal(ws?.url, `wss://gateway.test/v1/ws?${query}`);
    assert.equal(sockets.filter((socket) => socket.readyState < 2).length, 1);
    return ws;
  }
  function prices() { return elements.trades.children.map((row) => row.children.at(-1).textContent); }
  return {elements, sockets, requests, timers, request, respond, tick, socket, prices, advance: (ms) => { now += ms; }};
}

const hello = (epoch, seq = 1) => JSON.stringify({epoch, seq, type: 'hello', symbols: ['A', 'B']});
const trade = (epoch, seq, px, sym = 'A') => `${epoch ? `{"epoch":"${epoch}",` : '{'}"seq":${seq},"type":"trade","sym":"${sym}","px":${px},"ts":1000000000,"qty":1,"aggressor":"buy"}`;
const depth = (epoch, seq) => JSON.stringify({epoch, seq, type: 'depth', sym: 'A', bids: [[101, 1, 1]], asks: [[103, 1, 1]]});

async function bootstrapViewer(v, epoch = 'http-epoch') {
  await v.respond('/v1/symbols', 200, {symbols: ['A', 'B']});
  await v.respond('/v1/cursor', 200, {epoch, seq: 999});
  const ws = v.socket(filter());
  ws.open();
  return ws;
}

test('viewer preserves ordered trades across 1001, 1013, and an opaque upgrade failure', async () => {
  const v = recoveryViewer();
  const e = 'kafka';
  let ws = await bootstrapViewer(v);
  ws.event(hello(e, 3));
  ws.event(depth(e, 2)); // cached snapshot can be behind hello
  assert.equal(v.elements.bids.children[0].children.at(-1).textContent, '1.01');
  ws.event(trade(e, '9007199254740993', 105));
  ws.close(1001);
  assert.deepEqual(v.prices(), ['1.05']);
  await v.tick(312);
  ws = v.socket(cursorQuery(e, '9007199254740993'));
  ws.open();
  ws.event(trade(e, '9007199254740993', 105));
  ws.event(trade(e, '9007199254740994', 106));
  ws.close(1013);
  await v.tick(625);
  ws = v.socket(cursorQuery(e, '9007199254740994'));
  ws.close(1006);
  assert.equal(v.requests.length, 0);
  await v.tick(1250);
  const probe = `/v1/cursor/check?${cursorQuery(e, '9007199254740994')}`;
  const beforeProbe = v.sockets.length;
  await v.respond(probe, 503);
  assert.equal(v.sockets.length, beforeProbe);
  assert.deepEqual(v.prices(), ['1.06', '1.05']);
  await v.tick(2500);
  v.request(probe).reject(new Error('network down'));
  await flush();
  assert.equal(v.sockets.length, beforeProbe);
  await v.tick(5000);
  await v.respond(probe, 503);
  await v.tick(5000);
  await v.respond(probe, 200);
  ws = v.socket(cursorQuery(e, '9007199254740994'));
  ws.open();
  ws.event(hello(e)); // a replayed hello does not clear the rows
  v.advance(5000);
  ws.event(trade(e, '9007199254740995', 107));
  assert.deepEqual(v.prices(), ['1.07', '1.06', '1.05']);
  ws.close(1013);
  await v.tick(312); // applied progress on a stable connection resets backoff
  v.socket(cursorQuery(e, '9007199254740995'));
});

test('viewer resets on probe 409, close 4409, or a new live epoch', async () => {
  const v = recoveryViewer();
  let ws = await bootstrapViewer(v);
  ws.event(hello('e1'));
  ws.event(trade('e1', 2, 105));
  ws.close(1006);
  await v.tick(312);
  await v.respond(`/v1/cursor/check?${cursorQuery('e1', 2)}`, 409);
  assert.deepEqual(v.prices(), []);
  await v.respond('/v1/cursor', 200, {epoch: 'e2', seq: 999});
  ws = v.socket(filter());
  ws.open();
  ws.event(hello('e2'));
  ws.event(depth('e2', 1));
  assert.equal(v.elements.bids.children.length, 1);
  ws.event(trade('e2', 2, 106));
  ws.close(4409);
  assert.deepEqual(v.prices(), []);
  assert.equal(v.elements.bids.children.length, 0);
  await v.tick(625);
  await v.respond('/v1/cursor', 200, {epoch: 'e3'});
  ws = v.socket(filter());
  ws.open();
  ws.event(hello('e3'));
  ws.event(trade('e3', 2, 107));
  ws.event(hello('e4'));
  ws.event(trade('e4', 2, 108));
  assert.deepEqual(v.prices(), []);
  await v.tick(1250);
  await v.respond('/v1/symbols', 200, {symbols: ['A']});
  await v.respond('/v1/cursor', 200, {epoch: 'e4'});
  ws = v.socket(filter());
  ws.open();
  ws.event(hello('e4'));
  ws.event(trade('e4', 2, 108));
  assert.deepEqual(v.prices(), ['1.08']);
});

test('viewer retries an empty bootstrap and ignores a stale probe after symbol switch', async () => {
  const v = recoveryViewer();
  await v.respond('/v1/symbols', 503);
  await v.tick(312);
  await v.respond('/v1/symbols', 200, {symbols: null});
  await v.tick(625);
  const old = await bootstrapViewer(v);
  old.event(hello('e1'));
  old.event(trade('e1', 2, 105));
  old.close(1006);
  await v.tick(1250);
  const pending = v.request(`/v1/cursor/check?${cursorQuery('e1', 2)}`);
  v.elements.sym.value = 'B';
  v.elements.sym.onchange();
  assert.equal(pending.options.signal.aborted, true);
  await v.respond('/v1/cursor', 200, {epoch: 'e1'});
  const ws = v.socket(filter('B'));
  ws.open();
  ws.event(hello('e1'));
  ws.event(trade('e1', 3, 109, 'B'));
  pending.resolve({status: 409});
  old.event(trade('e1', 4, 105));
  old.close(4409);
  await flush();
  assert.deepEqual(v.prices(), ['1.09']);
  assert.equal(v.requests.length, 0);
  assert.equal(v.timers.size, 0);
  assert.equal(v.sockets.length, 2);
});

test('viewer confirms the unstamped snapshot epoch before it uses a cursor', async () => {
  const v = recoveryViewer();
  let ws = await bootstrapViewer(v, 'stale');
  ws.event(hello(undefined));
  ws.event(trade(undefined, 2, 105));
  ws.close(1001);
  await v.tick(312);
  await v.respond('/v1/cursor', 503);
  assert.deepEqual(v.prices(), ['1.05']);
  await v.tick(625);
  await v.respond('/v1/cursor', 200, {epoch: 'direct'});
  assert.deepEqual(v.prices(), []);
  ws = await bootstrapViewer(v, 'direct');
  ws.event(hello(undefined));
  ws.event(trade(undefined, 2, 106));
  ws.close(1001);
  await v.tick(1250);
  await v.respond('/v1/cursor', 200, {epoch: 'direct', seq: 999});
  ws = v.socket(cursorQuery('direct', 2));
  ws.open();
  ws.event(trade(undefined, 3, 107));
  assert.deepEqual(v.prices(), ['1.07', '1.06']);
});

test('viewer checks the symbol list when cursor validation fails', async () => {
  const v = recoveryViewer();
  const ws = await bootstrapViewer(v);
  ws.event(hello('e1'));
  ws.event(trade('e1', 2, 105));
  ws.close(1006);
  const probe = `/v1/cursor/check?${cursorQuery('e1', 2)}`;
  await v.tick(312);
  await v.respond(probe, 400);
  await v.respond('/v1/symbols', 200, {symbols: ['A', 'B']});
  assert.deepEqual(v.prices(), ['1.05']);
  await v.tick(625);
  await v.respond(probe, 400);
  await v.respond('/v1/symbols', 200, {symbols: ['B']});
  assert.equal(v.elements.sym.value, 'B');
  assert.deepEqual(v.prices(), []);
  await v.respond('/v1/cursor', 200, {epoch: 'e2'});
  v.socket(filter('B'));
});

// Runs the viewer's embedded script against a minimal DOM (no server, no
// browser) to check how integer-tick prices are displayed.
// Run: node --test internal/server/viewer.test.cjs   (Node.js 20+)
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

const html = fs.readFileSync(path.join(__dirname, 'web', 'index.html'), 'utf8');

test('viewer states the display price unit', () => {
  assert.match(html, /1 tick = 0\.01/);
  assert.match(html, /not an exchange tick size/);
});

test('integer ticks render as 1 tick = 0.01', () => {
  class Element {
    constructor() { this.children = []; this.textContent = ''; }
    appendChild(child) { this.children.push(child); }
    prepend(child) { this.children.unshift(child); }
    replaceChildren(...children) { this.children = children; }
  }
  const elements = Object.fromEntries(['asks', 'bids', 'trades', 'spread'].map((id) => [id, new Element()]));
  const script = html.match(/<script>([\s\S]*?)<\/script>/)?.[1];
  assert.ok(script, 'embedded viewer script');
  const viewer = vm.runInNewContext(`${script}\n({renderDepth, addTrade})`, {
    document: { getElementById: (id) => elements[id], createElement: () => new Element() },
    setInterval: () => {},
    fetch: () => new Promise(() => {}),
    Date,
  });
  viewer.renderDepth({ bids: [[15008, 150, 3]], asks: [[15009, 200, 1]] });
  viewer.addTrade({ ts: 1e9, px: 14999, qty: 100, aggressor: 'sell' });
  const price = (rowEl) => rowEl.children.at(-1).textContent;
  assert.equal(price(elements.bids.children[0]), '150.08');
  assert.equal(price(elements.asks.children[0]), '150.09');
  assert.equal(elements.spread.textContent, 'spread 0.01');
  assert.equal(price(elements.trades.children[0]), '149.99');
});

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

// Run the actual embedded viewer script against a small DOM, without a server.
test('integer-tick events render with an explicit simulation price assumption', () => {
  const html = fs.readFileSync(path.join(__dirname, 'web', 'index.html'), 'utf8');
  const sections = [...html.matchAll(/<section>([\s\S]*?)<\/section>/g)];
  assert.equal(sections.length, 2);
  for (const [, section] of sections) {
    assert.match(section, /<th>price[\s\S]*?시뮬레이션 가격[\s\S]*?1틱=0\.01 표시 가정[\s\S]*?<\/th>/);
    assert.match(section, /실제 종목별 호가 단위 아님/);
  }

  class Element {
    constructor() { this.children = []; this.textContent = ''; }
    appendChild(child) { this.children.push(child); }
    prepend(child) { this.children.unshift(child); }
    replaceChildren(...children) { this.children = children; }
  }
  const elements = Object.fromEntries(['asks', 'bids', 'trades', 'spread'].map((id) => [id, new Element()]));
  const document = {
    getElementById: (id) => elements[id],
    createElement: () => new Element(),
  };
  const script = html.match(/<script>([\s\S]*?)<\/script>/)?.[1];
  assert.ok(script, 'embedded viewer script');
  const viewer = vm.runInNewContext(`${script}\n({renderDepth, addTrade})`, {
    document,
    setInterval: () => {},
    fetch: () => new Promise(() => {}),
    Date,
  });
  // README's NDJSON examples have integer ticks, not monetary quote increments.
  viewer.renderDepth(JSON.parse('{"seq":1,"type":"depth","sym":"SOL-USD","bids":[[15008,150,3]],"asks":[[15009,200,1]]}'));
  viewer.addTrade(JSON.parse('{"seq":2,"ts":1000000000,"type":"trade","sym":"SOL-USD","px":14999,"qty":100,"aggressor":"sell"}'));
  assert.equal(elements.bids.children[0].children[2].textContent, '150.08');
  assert.equal(elements.asks.children[0].children[2].textContent, '150.09');
  assert.equal(elements.spread.textContent, 'spread 0.01');
  assert.equal(elements.trades.children[0].children[3].textContent, '149.99');
});

const test = require('node:test');
const assert = require('node:assert/strict');
const {resolve, acknowledgement} = require('./command.cjs');
const catalog = require('./workloads.json');

test('default and metric-only commands select all eligible workloads', () => {
  const {selection} = resolve([]);
  assert.deepEqual(selection.latency, Object.keys(catalog));
  assert.equal(selection.latency.length, 9);
  assert.deepEqual(selection.mst, ['nexmark-q1', 'nexmark-q2', 'nexmark-q5', 'ysb-filter']);
  assert.deepEqual(resolve(['latency']).selection, {...selection, mst: []});
  assert.deepEqual(resolve(['mst']).selection, {...selection, latency: []});
  assert.deepEqual(resolve(['nexmark-q1']).selection, {latency: ['nexmark-q1'], mst: ['nexmark-q1']});
  assert.deepEqual(resolve(['latency', 'nexmark-q1']).selection, {latency: ['nexmark-q1'], mst: []});
});

test('tags intersect before applying metric availability', () => {
  const joins = {latency: ['nexmark-q5', 'nexmark-q8'], mst: ['nexmark-q5']};
  assert.deepEqual(resolve(['tag:join']).selection, joins);
  assert.deepEqual(resolve(['mst', 'tag:join']).selection, {...joins, latency: []});
  assert.deepEqual(resolve(['latency', 'tag:aggregation', 'tag:join']).selection,
    {latency: ['nexmark-q5'], mst: []});
  assert.deepEqual(resolve(['tag:stateless', 'tag:filter']).selection.latency, ['nexmark-q2', 'ysb-filter']);
});

test('errors and help never submit a selection', () => {
  for (const args of [['tag:'], ['tag:unknown'], ['tag:join', 'tag:stateless'], ['tag:join', 'tag:join'],
    ['nexmark-q7'], ['mst', 'nexmark-q8'], ['mst', 'tag:riotbench'], ['latency', 'mst'],
    ['help', 'tag:join'], ['nexmark-q1', 'tag:nexmark'], ['constructor']]) {
    const result = resolve(args);
    assert.equal(result.selection, undefined);
    assert.match(result.message, /benchmark help/);
  }
  const help = resolve(['help']);
  assert.equal(help.selection, undefined);
  for (const [name, entry] of Object.entries(catalog)) {
    assert.ok(help.message.includes(name));
    for (const tag of entry.tags) assert.ok(help.message.includes(tag));
  }
});

test('acknowledgement includes resolved stages, baseline policy and request link', () => {
  const args = ['tag:join'];
  const body = acknowledgement(args, resolve(args).selection, 'abc123', 'https://example.org/run');
  for (const value of ['/benchmark tag:join', 'abc123', 'Latency', 'MST', 'nexmark-q8',
    'nexmark-q5', 'main', '36 hours', 'https://example.org/run']) assert.ok(body.includes(value));
  assert.ok(!body.includes('ysb-filter'));
});

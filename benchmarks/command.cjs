const catalog = require('./workloads.json');
const names = Object.keys(catalog);
const metrics = ['latency', 'mst'];
const tags = new Set(names.flatMap(name => catalog[name].tags));
const code = value => '`' + value + '`';
const list = values => values.map(code).join(', ');
const usage = '/benchmark [latency|mst] [workload | tag:NAME ...]';

function help() {
  return [
    '### Benchmark commands',
    code(usage),
    'Omit the metric to request both where supported. Multiple tags must all match.',
    'Examples: `/benchmark latency nexmark-q1`, `/benchmark tag:join`, `/benchmark mst tag:join tag:aggregation`.',
    '',
    '| Workload | Metrics | Tags |',
    '| --- | --- | --- |',
    ...names.map(name => {
      const entry = catalog[name];
      return `| ${code(name)} | ${entry.metrics.join(', ')} | ${list(entry.tags)} |`;
    }),
  ].join('\n');
}

function resolve(args) {
  if (args.length === 1 && args[0] === 'help') return {message: help()};
  const reject = reason => ({message: reason + ' Use `/benchmark help` for supported metrics, workloads and tags.'});
  const metric = metrics.includes(args[0]) ? args[0] : null;
  const selectors = metric ? args.slice(1) : args;
  let matches = names;
  if (selectors.length === 1 && names.includes(selectors[0])) {
    matches = selectors;
  } else if (selectors.length) {
    if (!selectors.every(token => token.startsWith('tag:'))) {
      return reject('Expected one workload ID or a list of tags. Usage: ' + code(usage));
    }
    const requested = selectors.map(token => token.slice(4));
    if (requested.some(tag => !tags.has(tag))) return reject('Unknown or empty tag.');
    if (new Set(requested).size !== requested.length) return reject('Each tag can appear only once.');
    matches = names.filter(name => requested.every(tag => catalog[name].tags.includes(tag)));
    if (!matches.length) return reject('No workload matches all requested tags.');
  }

  const selection = {};
  for (const kind of metrics) {
    selection[kind] = metric && metric !== kind ? [] :
      matches.filter(name => catalog[name].metrics.includes(kind));
  }
  if (!selection.latency.length && !selection.mst.length) {
    return reject('The selected workloads do not support the requested metric.');
  }
  return {selection};
}

function acknowledgement(args, selection, sha, url) {
  return [
    '### Benchmark comparison requested',
    code(['/benchmark', ...args].join(' ')) + ' for ' + code(sha),
    '',
    ...metrics.filter(kind => selection[kind].length).map(kind =>
      `- **${kind === 'mst' ? 'MST' : 'Latency'}** — ${list(selection[kind])}`),
    '',
    'fat2 will compare against the latest compatible scheduled Nightly on `main` within 36 hours. ' +
      'Stages without comparable results are skipped. If none qualify, the comparison cannot run.',
    `[Track the request](${url})`,
  ].join('\n');
}

module.exports = {resolve, acknowledgement};

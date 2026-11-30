/**
 * Runs streamWithFailover against a local fake upstream. Every case below is a
 * failure that a non-streaming client would never see: the HTTP status is 200
 * and the error arrives as an SSE event.
 *
 *   node test.mjs
 */
import http from 'node:http';
import assert from 'node:assert/strict';
import { streamWithFailover, CircuitBreaker } from './streamfailover.mjs';

const sse = (obj) => `data: ${JSON.stringify(obj)}\n\n`;
const content = (t) => sse({ choices: [{ delta: { content: t } }] });
const roleOnly = () => sse({ choices: [{ delta: { role: 'assistant' } }] });
const inStreamError = (m) => sse({ error: { message: m, type: 'overloaded' } });

function startUpstream() {
  const server = http.createServer((req, res) => {
    let raw = '';
    req.on('data', (c) => (raw += c));
    req.on('end', async () => {
      const model = JSON.parse(raw || '{}').model;
      const send = (s) => res.write(s);
      const wait = (ms) => new Promise((r) => setTimeout(r, ms));
      if (model === 'busy') { res.writeHead(429); return res.end('slow down'); }
      res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache' });
      if (model === 'err-first') {
        send(': status queued\n\n'); await wait(30);
        send(inStreamError('model capacity')); return res.end();
      }
      if (model === 'role-then-err') {
        send(roleOnly()); await wait(20);
        send(inStreamError('cold start failed')); return res.end();
      }
      if (model === 'stall') {
        for (let i = 0; i < 40; i++) { send(': keepalive\n\n'); await wait(50); }
        return res.end();
      }
      if (model === 'commit-then-err') {
        send(content('partial ')); await wait(20);
        send(inStreamError('upstream reset mid-stream')); return res.end();
      }
      // 'good'
      for (const t of ['Hel', 'lo', '!']) { send(content(t)); await wait(10); }
      send('data: [DONE]\n\n');
      res.end();
    });
  });
  return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(server)));
}

const server = await startUpstream();
const url = `http://127.0.0.1:${server.address().port}/v1/chat/completions`;

const results = [];
const check = (name, fn) => {
  try { fn(); results.push(['PASS', name, '']); }
  catch (e) { results.push(['FAIL', name, e.message]); }
};

async function run(models, opts = {}) {
  const seen = [];
  const r = await streamWithFailover({
    models, url, body: { messages: [{ role: 'user', content: 'hi' }] },
    ttftMs: opts.ttftMs ?? 300, holdMs: opts.holdMs ?? 30,
    breaker: opts.breaker, onChunk: (c) => seen.push(c),
  });
  return { ...r, seen };
}

// 1. 200 + keepalive + in-stream error before any content: must fail over.
{
  const r = await run(['err-first', 'good']);
  check('in-stream error before content fails over', () => {
    assert.equal(r.model, 'good');
    assert.equal(r.seen.map((c) => c.choices?.[0]?.delta?.content ?? '').join(''), 'Hello!');
    assert.equal(r.attempts[0].outcome.startsWith('pre-commit'), true);
  });
}

// 2. A role-only delta is not commitment.
{
  const r = await run(['role-then-err', 'good']);
  check('role-only delta does not commit the stream', () => {
    assert.equal(r.model, 'good');
    assert.equal(r.seen.length, 3);
  });
}

// 3. Keepalives prove the socket is alive, not that the job will run.
{
  const r = await run(['stall', 'good'], { ttftMs: 200 });
  check('stall trips the time-to-first-token deadline', () => {
    assert.equal(r.model, 'good');
    assert.match(r.attempts[0].outcome, /pre-commit|aborted/);
  });
}

// 4. A plain HTTP failure still fails over.
{
  const r = await run(['busy', 'good']);
  check('429 fails over', () => {
    assert.equal(r.model, 'good');
    assert.equal(r.attempts[0].outcome, 'http-429');
  });
}

// 5. A healthy stream is passed through unchanged.
{
  const r = await run(['good']);
  check('healthy stream passes through', () => {
    assert.equal(r.model, 'good');
    assert.equal(r.committed, true);
    assert.equal(r.terminal, null);
    assert.equal(r.seen.map((c) => c.choices?.[0]?.delta?.content ?? '').join(''), 'Hello!');
  });
}

// 6. After commit there is no invisible failover: the client gets a terminal error.
{
  const r = await run(['commit-then-err', 'good']);
  check('error after commit is reported, not swallowed', () => {
    assert.equal(r.model, 'commit-then-err');
    assert.ok(r.terminal && r.terminal.error.phase === 'post-commit');
    assert.equal(r.seen.at(-1), r.terminal);
    assert.equal(r.seen.map((c) => c.choices?.[0]?.delta?.content ?? '').join(''), 'partial ');
  });
}

// 7. Circuit breaker stops paying the discovery cost on every request.
{
  const breaker = new CircuitBreaker({ threshold: 1, cooldownMs: 10_000 });
  await run(['err-first', 'good'], { breaker });
  const r = await run(['err-first', 'good'], { breaker });
  check('open circuit skips the failing model', () => {
    assert.equal(r.attempts[0].outcome, 'skipped-open-circuit');
    assert.equal(r.model, 'good');
  });
}

server.close();
for (const [status, name, msg] of results) console.log(`${status} ${name}${msg ? ' :: ' + msg : ''}`);
const failed = results.filter((r) => r[0] === 'FAIL').length;
console.log(`\n${results.length - failed}/${results.length} passed`);
process.exit(failed ? 1 : 0);

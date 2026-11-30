/**
 * Streamed LLM call with failover, where the failure arrives INSIDE a 200 SSE stream.
 *
 * The rule this implements: a 200 and a first `data:` line are not commitment.
 * The stream is committed only when the first *content* delta arrives (text or a
 * tool call). Before that, any in-stream error, stall or reset is a failover.
 * After that, a transparent failover is impossible, so the client gets a terminal
 * error event it can retry on.
 */

export class CircuitBreaker {
  constructor({ threshold = 3, cooldownMs = 60_000 } = {}) {
    this.threshold = threshold;
    this.cooldownMs = cooldownMs;
    this.state = new Map(); // model -> { failures, openUntil }
  }
  skip(model) {
    const s = this.state.get(model);
    return !!(s && s.openUntil > Date.now());
  }
  ok(model) {
    this.state.delete(model);
  }
  fail(model) {
    const s = this.state.get(model) || { failures: 0, openUntil: 0 };
    s.failures += 1;
    if (s.failures >= this.threshold) s.openUntil = Date.now() + this.cooldownMs;
    this.state.set(model, s);
  }
}

/** Incremental SSE parser: feed decoded text, get back complete events. */
export function sseEvents(buffer) {
  const out = [];
  let rest = buffer;
  let idx;
  // Events are separated by a blank line; \r\n\r\n and \n\n both occur in the wild.
  while ((idx = rest.search(/\r?\n\r?\n/)) !== -1) {
    const block = rest.slice(0, idx);
    rest = rest.slice(idx).replace(/^\r?\n\r?\n/, '');
    let event = null;
    const data = [];
    for (const line of block.split(/\r?\n/)) {
      if (line.startsWith(':')) continue;            // keepalive comment
      const m = /^(event|data|id|retry):\s?(.*)$/.exec(line);
      if (!m) continue;
      if (m[1] === 'event') event = m[2];
      else if (m[1] === 'data') data.push(m[2]);
    }
    if (event !== null || data.length) out.push({ event, data: data.join('\n') });
  }
  return { events: out, rest };
}

/** True when this chunk carries real output (not just a role announcement). */
export function isContent(chunk) {
  const d = chunk?.choices?.[0]?.delta;
  if (!d) return false;
  if (typeof d.content === 'string' && d.content.length > 0) return true;
  if (Array.isArray(d.tool_calls) && d.tool_calls.length > 0) return true;
  return false;
}

export function errorOf(chunk) {
  if (!chunk || typeof chunk !== 'object') return null;
  if (chunk.error) return typeof chunk.error === 'string' ? { message: chunk.error } : chunk.error;
  return null;
}

/**
 * Try each model in order. Returns { model, chunks, committed, attempts }.
 * `onChunk` receives content chunks only after commit.
 */
export async function streamWithFailover({
  models,
  url,
  body,
  headers = {},
  ttftMs = 20_000,
  holdMs = 250,
  breaker = new CircuitBreaker(),
  fetchImpl = fetch,
  onChunk = () => {},
  signal = undefined,
} = {}) {
  const attempts = [];
  for (const model of models) {
    if (breaker.skip(model)) {
      attempts.push({ model, outcome: 'skipped-open-circuit' });
      continue;
    }
    const ac = new AbortController();
    const onOuter = () => ac.abort(new Error('caller-aborted'));
    signal?.addEventListener('abort', onOuter, { once: true });
    let timer = null;
    try {
      const res = await fetchImpl(url, {
        method: 'POST',
        headers: { 'content-type': 'application/json', ...headers },
        body: JSON.stringify({ ...body, model, stream: true }),
        signal: ac.signal,
      });
      if (!res.ok) {
        attempts.push({ model, outcome: `http-${res.status}` });
        breaker.fail(model);
        continue;
      }
      const reader = res.body.getReader();
      const decoder = new TextDecoder();
      let buf = '';
      let committed = false;
      const chunks = [];
      const held = [];        // content chunks held briefly so a failover stays invisible
      let holdTimer = null;

      const flushHeld = () => {
        for (const c of held.splice(0)) { chunks.push(c); onChunk(c); }
        if (holdTimer) { clearTimeout(holdTimer); holdTimer = null; }
      };
      const commit = () => {
        committed = true;
        if (timer) { clearTimeout(timer); timer = null; }
        if (holdMs > 0) holdTimer = setTimeout(flushHeld, holdMs);
        else flushHeld();
      };

      timer = setTimeout(() => ac.abort(new Error('ttft')), ttftMs);

      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buf += decoder.decode(value, { stream: true });
        const parsed = sseEvents(buf);
        buf = parsed.rest;
        for (const ev of parsed.events) {
          if (ev.data === '[DONE]') continue;
          let chunk;
          try { chunk = JSON.parse(ev.data); } catch { continue; }
          const err = errorOf(chunk) || (ev.event === 'error' ? { message: ev.data } : null);
          if (err) {
            if (!committed) throw Object.assign(new Error(err.message || 'in-stream error'), { phase: 'pre-commit' });
            // Committed: we cannot fail over invisibly. Tell the client, honestly.
            const terminal = { error: { message: err.message || 'upstream failed mid-stream', phase: 'post-commit' } };
            const last = held.splice(0);
            for (const c of last) { chunks.push(c); onChunk(c); }
            chunks.push(terminal); onChunk(terminal);
            attempts.push({ model, outcome: 'failed-after-commit' });
            breaker.fail(model);
            return { model, chunks, committed: true, attempts, terminal };
          }
          if (!committed && isContent(chunk)) commit();
          if (committed) { held.push(chunk); } else { /* keep parsing; nothing escapes yet */ }
        }
      }
      if (!committed) throw Object.assign(new Error('stream ended before any content'), { phase: 'pre-commit' });
      flushHeld();
      attempts.push({ model, outcome: 'ok' });
      breaker.ok(model);
      return { model, chunks, committed: true, attempts, terminal: null };
    } catch (e) {
      const phase = e?.phase || (ac.signal.aborted ? 'aborted' : 'transport');
      attempts.push({ model, outcome: phase + ': ' + (e?.message || e?.name || 'error') });
      breaker.fail(model);
      // The socket must actually close, or a slow upstream keeps generating (and billing).
      continue;
    } finally {
      if (timer) clearTimeout(timer);
      signal?.removeEventListener?.('abort', onOuter);
    }
  }
  return { model: null, chunks: [], committed: false, attempts, terminal: null };
}

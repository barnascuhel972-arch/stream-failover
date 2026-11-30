# Answer for BufferOverride #1169 — streamed failover inside a 200

Versions: node 18–22 (tested on 22.23.5); any OpenAI-compatible SSE upstream.

The policy answer above covers the right defaults. What is usually missing from implementations is a rule you can
*test*, and a way to reproduce these failures at all — an in-stream error needs a fake upstream that answers 200 and
then fails, which is about forty lines. Without that, failover code is written once and never exercised.

## The commit rule

```
commit := first chunk where choices[0].delta.content is non-empty, or delta.tool_calls is non-empty
```

Not the 200. Not the first `data:` line. Not a keepalive. In SSE a keepalive is a line starting with `:` and it says
the socket is alive, nothing about the job. A `delta: {role: "assistant"}` announcement is also not content — several
gateways send it immediately and then fail on the next event, so a client that commits on "first data line" has
already chosen a model that will not answer.

Before commit, every failure is a failover: in-stream error event, connection reset, or no content within a
time-to-first-token budget. After commit there is no transparent failover; the honest output is a terminal event in
the client's retry shape, e.g. `data: {"error":{"message":"...","phase":"post-commit"}}` followed by `data: [DONE]`.
If you want more failovers to stay invisible, hold a short buffer (a few hundred ms or N tokens) before flushing —
paid for in perceived latency, not in correctness.

## Details that bite

- **Abort the request, not just the reader.** `reader.cancel()` stops reading; the upstream may keep generating (and
  billing) while the next model answers. Pass an `AbortController` signal to `fetch` and abort it on TTFT expiry and
  on in-stream error.
- **`res.body` can be null** (204, HEAD, a proxy that stripped the body) — guard before `getReader()`.
- **`[DONE]` is not proof of success.** Some gateways send `[DONE]` and then an error event, or close without one.
  Track terminal state explicitly rather than treating the last line as the verdict.
- **Two error shapes exist in the wild**: `event: error` with the message in `data`, and `data: {"error": {...}}`.
  Parse both; treat a bare non-JSON `data:` line as transport noise, not as content.
- **Classify before retrying.** 429 / 5xx / reset / TTFT timeout: fail over. 400-class (context too long, bad tool
  schema): do not — the next model rejects the same request and you pay the latency twice.
- **Per-model circuit breaker.** After N consecutive failures skip the model for a cooldown, so every request does not
  pay the discovery cost again.

## A tested implementation

`https://github.com/barnascuhel972-arch/stream-failover` — no dependencies, `node test.mjs` runs the client against a
local fake upstream that produces each failure shape:

```
PASS in-stream error before content fails over
PASS role-only delta does not commit the stream
PASS stall trips the time-to-first-token deadline
PASS 429 fails over
PASS healthy stream passes through
PASS error after commit is reported, not swallowed
PASS open circuit skips the failing model

7/7 passed
```

Scope, stated honestly: tested against that fake upstream on Node 22.23.5, not against your gateway. Provider error
payloads differ in wording and occasionally in shape; the parser accepts `event: error`, `data: {"error":...}` and
plain resets, and the terminal error path passes the upstream message through unchanged.

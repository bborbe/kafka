---
status: completed
spec: [bug-nuke-dev-ge]
summary: Extended IsTransientBrokerError to classify sarama.ErrLeaderNotAvailable and sarama.ErrNotLeaderForPartition as transient, added direct unit tests and consumer-path table rows, and documented the change in CHANGELOG Unreleased.
execution_id: f0cdb306-9125-557c-a821-2acc57f96404-exec-015-spec-bug-nuke-dev-ge-classify-leader-election-errors
dark-factory-version: dev
created: "2026-12-13T11:40:00Z"
queued: "2026-12-13T11:50:55Z"
started: "2026-12-13T11:50:57Z"
completed: "2026-12-13T11:55:14Z"
task: f0cdb306-9125-557c-a821-2acc57f96404
---

<!--
OPEN QUESTIONS / DECISIONS FOR THE HUMAN REVIEWER (non-interactive run):
1. The spec text says "ErrNotLeader". sarama v1.61.1 has NO symbol named `ErrNotLeader`.
   KError 6 (the Sentry NUKE-DEV-GE error) is `sarama.ErrNotLeaderForPartition`;
   KError 5 is `sarama.ErrLeaderNotAvailable`. This prompt uses those exact constants.
2. Adding these two KErrors to IsTransientBrokerError ALSO changes the consumer path
   (kafka_consumer-offset.go `handleConsumerError`), which uses the same classifier to mark
   errors transient for a downstream reporter. This prompt treats leader-election errors as
   transient on BOTH the startup path and the consumer path, per the spec's unqualified
   "add ... to IsTransientBrokerError". If the reviewer wants startup-only classification,
   that requires a different (path-specific) design and should be flagged before approve.
-->

# Classify Kafka leader-election errors as transient broker errors

<summary>
- A Kafka "not leader" / "leader not available" broker response is now treated as a temporary, retryable condition
- Previously only connection drops, unexpected stream ends, and unavailable-broker responses were treated as temporary
- Partition leader elections during startup and during consumption no longer look like permanent failures to the transient-error classifier
- The change only affects how errors are recognised as transient; it does not change how any error is recovered or surfaced
- Genuinely permanent errors (authentication failures, offset out of range, corruption, unrelated errors) stay permanent
- New tests cover the bare broker response, the wrapped form produced during startup, and the consumer-error form
- No new dependency, no config flag, no metric, no log line is introduced
</summary>

<objective>
Extend `IsTransientBrokerError` in `kafka_consumer-offset.go` so that Kafka partition-leader-election errors — `sarama.ErrLeaderNotAvailable` (KError 5) and `sarama.ErrNotLeaderForPartition` (KError 6) — are classified as transient, in addition to the existing set. This is the classification half of the NUKE-DEV-GE fix; it lets the startup high-water-mark path retry these errors (implemented in the follow-up prompt) and lets the consumer path mark them transient.
</objective>

<context>
No `CLAUDE.md` exists in this repo. Read `docs/dod.md` for conventions, but note its "Tests use Ginkgo/Gomega conventions" line is stale for `package kafka` internal tests: `kafka_suite_test.go` already holds the single `RunSpecs` for the test binary, so internal tests use plain `func Test` with hand-written fakes. Do not convert the new tests to Ginkgo.

Read before changing anything:
- `kafka_consumer-offset.go` — the current `IsTransientBrokerError` (it does `cause := errors.Cause(err)` then a chain of `errors.Is(cause, ...)`). Note this file aliases the standard library as `stderrors` and imports `github.com/bborbe/errors` as `errors`. Also read `handleConsumerError`, which calls `IsTransientBrokerError` — that is the consumer-path blast radius of this change.
- `kafka_consumer-offset_internal_test.go` — the existing transient test `TestConsume_TransientBrokerErrorSatisfiesMarker` (a table that drives the real `Consume(ctx)` and asserts the structural `interface{ Transient() bool }` marker) and the in-package fakes (`fakePartitionConsumer`, `newTransientTestConsumer`, `newConsumerError`). Match this file's plain `func Test` style.

Verified sarama v1.61.1 facts (do not re-derive, but you may confirm in `/go-cache/mod/github.com/!i!b!m/sarama@v1.61.1/errors.go`):
- `type KError int16`; `ErrLeaderNotAvailable KError = 5`; `ErrNotLeaderForPartition KError = 6`; `ErrBrokerNotAvailable KError = 8`. There is no `ErrNotLeader`.
- `client.GetOffset` returns the offset-response block's `block.Err` directly, i.e. a bare `sarama.KError`. `HighWaterMark`/`HighWaterMarks` wrap it with `bborbe/errors.Wrapf`.
- `bborbe/errors.Cause` delegates to `github.com/pkg/errors.Cause`, which walks `Cause() error`; both `pkg/errors` wrappers and `bborbe/errors` `dataError` expose `Cause()`, so `Cause` reaches the inner `KError`.
- `sarama.KError` is a comparable value type with no `Is`/`Unwrap` method, so `errors.Is(cause, sarama.ErrNotLeaderForPartition)` matches by interface equality.
- `*sarama.ConsumerError` (value receiver `ConsumerError`) implements `Unwrap() error`, so `errors.Is(consumerErr, sarama.ErrNotLeaderForPartition)` reaches the wrapped KError even though `errors.Cause` does not unwrap it (ConsumerError has no `Cause()`).

Coding-plugin docs (in-container paths):
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-error-wrapping-guide.md` — `github.com/bborbe/errors` idioms.
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-testing-guide.md` — table-driven test conventions.
</context>

<requirements>
1. In `kafka_consumer-offset.go`, extend `IsTransientBrokerError`. Change the existing return expression from:

   ```go
   return errors.Is(cause, io.EOF) ||
       errors.Is(cause, io.ErrUnexpectedEOF) ||
       errors.Is(cause, syscall.ECONNREFUSED) ||
       errors.Is(cause, syscall.ECONNRESET) ||
       errors.Is(cause, sarama.ErrBrokerNotAvailable)
   ```

   to add two clauses (keep the existing clauses and order; append the new ones):

   ```go
   return errors.Is(cause, io.EOF) ||
       errors.Is(cause, io.ErrUnexpectedEOF) ||
       errors.Is(cause, syscall.ECONNREFUSED) ||
       errors.Is(cause, syscall.ECONNRESET) ||
       errors.Is(cause, sarama.ErrBrokerNotAvailable) ||
       errors.Is(cause, sarama.ErrLeaderNotAvailable) ||
       errors.Is(cause, sarama.ErrNotLeaderForPartition)
   ```

   Do NOT use `sarama.ErrNotLeader` — it does not exist in sarama v1.61.1. The KError 6 constant is `sarama.ErrNotLeaderForPartition`. Do NOT add a `sarama.KError` type assertion or change the `cause := errors.Cause(err)` line; `errors.Is` already matches the bare KError via equality and the `*sarama.ConsumerError` via its `Unwrap`.

2. Update the `IsTransientBrokerError` doc comment so it names the new class: mention that a partition leader election (`ErrLeaderNotAvailable` / `ErrNotLeaderForPartition`) is also treated as transient. Keep the existing explanation of unexpected stream end / refused / reset connection / unavailable broker.

3. In `kafka_consumer-offset_internal_test.go`, add a new direct unit test `TestIsTransientBrokerError` (plain `func Test`, table-driven) that calls `IsTransientBrokerError` directly. It MUST cover at least:
   - `nil` → false
   - `io.EOF` → true (regression)
   - `sarama.ErrBrokerNotAvailable` → true (regression)
   - `sarama.ErrLeaderNotAvailable` → true
   - `sarama.ErrNotLeaderForPartition` → true
   - a `bborbe/errors.Wrapf`-wrapped `sarama.KError(sarama.ErrNotLeaderForPartition)` → true (the exact startup shape: `HighWaterMark` wraps a bare KError)
   - a double-wrapped `sarama.KError(sarama.ErrLeaderNotAvailable)` (wrap the wrap) → true
   - a `*sarama.ConsumerError{Err: sarama.ErrNotLeaderForPartition}` → true (the consumer-path shape)
   - `sarama.ErrOffsetOutOfRange` → false
   - `sarama.ErrSASLAuthenticationFailed` → false
   - an unrelated `stderrors.New("boom")` → false
   Use `errors.Wrapf(context.Background(), ...)` from `github.com/bborbe/errors` for the wrapped cases (the file already imports it as `errors`). Assert `IsTransientBrokerError(tt.err) == tt.want`; on failure include the error value in the message.

4. In the existing `TestConsume_TransientBrokerErrorSatisfiesMarker` table, add two rows so the consumer path is proven to mark them:
   - `{name: "leader not available", err: sarama.ErrLeaderNotAvailable, transient: true}`
   - `{name: "not leader for partition", err: sarama.ErrNotLeaderForPartition, transient: true}`
   Leave every existing row unchanged, including the negative rows (`rebalance timeout`, `auth failure`, `offset out of range`, `corruption`) — those MUST remain `transient: false`.

5. Do not change `handleConsumerError`, `transientError`, `Consume`, `consumeMessages`, or any recovery path. This prompt only changes the classification predicate and its tests.

6. Do not add a metric, a log line, a config flag, a tunable cause list, or a new dependency. `go.mod` / `go.sum` must be unchanged.
</requirements>

<constraints>
- Do NOT commit — dark-factory handles git.
- Only `ErrLeaderNotAvailable` (KError 5) and `ErrNotLeaderForPartition` (KError 6) are added; there is no `sarama.ErrNotLeader`.
- Keep non-transient errors non-transient: `ErrOffsetOutOfRange`, `ErrSASLAuthenticationFailed`, corruption-class errors, and arbitrary errors must return false.
- Do not alter the recovery/fatal behaviour of any error — this prompt classifies only (consistent with the existing `Transient()` marker design).
- Use `github.com/bborbe/errors` for wrapping; never `fmt.Errorf`.
- Internal-package tests use plain `testing.T`, not Ginkgo (see `<context>`); do not add a second `RunSpecs`.
- No new dependency; `go.mod` and `go.sum` unchanged.
- Existing tests must still pass.
</constraints>

<verification>
Run `ROOTDIR=/workspace make precommit` — must pass (format + lint + generate + test + checks + license).
Run `go test -run 'TestIsTransientBrokerError|TestConsume_TransientBrokerErrorSatisfiesMarker' -count=1 .` — must pass.

Both must pass. The `-run` line fails loudly if either named test is renamed away (a renamed test makes the selector match nothing and exit 0, so this asserts the tests actually exist and run).
</verification>

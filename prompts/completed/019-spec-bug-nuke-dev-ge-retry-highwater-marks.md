---
status: completed
spec: [bug-nuke-dev-ge]
summary: Added bounded context-aware retry to the startup high-water-mark lookup so transient partition leader-election errors no longer fail startup, with internal constants, fake extension, four tests, and a changelog entry.
execution_id: f0cdb306-9125-557c-a821-2acc57f96404-exec-019-spec-bug-nuke-dev-ge-retry-highwater-marks
dark-factory-version: dev
created: "2026-12-13T11:41:00Z"
queued: "2026-12-13T11:55:46Z"
started: "2026-12-13T11:55:49Z"
completed: "2026-12-13T11:58:32Z"
task: f0cdb306-9125-557c-a821-2acc57f96404
---

<!--
OPEN QUESTIONS / DECISIONS FOR THE HUMAN REVIEWER (non-interactive run):
1. The spec does not pin retry bounds. Chosen defaults: 6 attempts total, base delay 500ms,
   doubling each retry, capped at 5s (worst-case ~12.5s of waiting before giving up). These
   are internal constants (no config knob, per YAGNI) — tune here if the reviewer prefers a
   different budget. The total must remain bounded so a truly dead broker still fails startup.
2. The retry is intentionally scoped to the startup path in `createTriggerOffsets` only, per the
   spec. The public `HighWaterMarks` / `HighwaterMarkProvider` are left WITHOUT retry so other
   callers are unaffected.
3. This prompt DEPENDS on prompt 1 (`1-spec-bug-nuke-dev-ge-classify-leader-election-errors.md`):
   the retry only treats a leader-election KError as retryable once `IsTransientBrokerError`
   classifies it. Run prompt 1 first.
-->

# Retry the startup high-water-mark lookup with bounded backoff

<summary>
- Service startup no longer fails on a single Kafka partition leader election
- The high-water-mark lookup at startup is retried a bounded number of times with increasing backoff
- Retries stop immediately on a permanent error, so genuine misconfiguration still fails fast
- A service shutdown cancels an in-progress wait promptly instead of blocking to the end of the backoff
- If every retry is exhausted the startup still fails, so a genuinely broken broker is never masked
- The retry lives only on the startup path; the general high-water-mark helper and its other callers are unchanged
- No new dependency, no config flag, no metric is introduced; one changelog entry is added
</summary>

<objective>
Wrap the `HighWaterMarks` call inside `createTriggerOffsets` (`kafka_consumer-offset-highwater-marks.go`) in a bounded, context-aware retry/backoff that retries only when `IsTransientBrokerError` reports the error transient. This is the recovery half of the NUKE-DEV-GE fix: a transient `ErrNotLeaderForPartition` / `ErrLeaderNotAvailable` during startup (partition leader election) must not fail the service; non-transient errors remain fatal.
</objective>

<context>
No `CLAUDE.md` exists in this repo. Read `docs/dod.md` for conventions; its "Tests use Ginkgo/Gomega conventions" line is stale for `package kafka` internal tests (one `RunSpecs` already lives in `kafka_suite_test.go`), so use plain `func Test` with hand-written fakes. Do not convert to Ginkgo.

Prerequisite: prompt `1-spec-bug-nuke-dev-ge-classify-leader-election-errors.md` must already be merged, so `IsTransientBrokerError` returns true for `sarama.ErrLeaderNotAvailable` and `sarama.ErrNotLeaderForPartition`.

Read before changing anything:
- `kafka_consumer-offset-highwater-marks.go` — `createTriggerOffsets` currently does `currentHighWaterMarks, err := HighWaterMarks(ctx, saramaClient, topic)` at the top (the line the Sentry issue points at). This is the only caller of `HighWaterMarks` on the startup path.
- `kafka_highwatermarks.go` — `HighWaterMarks(ctx, saramaClient, topic) (PartitionOffsets, error)` and `HighWaterMark(...)` which calls `saramaClient.GetOffset(topic, partition, sarama.OffsetNewest)` and wraps its error with `bborbe/errors.Wrapf`. Do NOT add retry here; other callers (`HighwaterMarkProvider`) must stay unchanged.
- `kafka_consumer-offset.go` — `IsTransientBrokerError` (the classifier this prompt consumes) and the `libtime "github.com/bborbe/time"` import alias.
- `kafka_partition-offsets.go` — `type PartitionOffsets map[Partition]Offset` (the return type of `HighWaterMarks`).
- `kafka_consumer-offset_internal_test.go` — the in-package fakes you will extend: `testSaramaClient` (implements `sarama.Client`; its `GetOffset` currently returns `(0, nil)` and `Partitions` returns its `partitions` field) and `fakeWaiter` (`Wait(context.Context, libtime.Duration) error { return nil }`). Keep plain `func Test`.

Verified API facts (do not re-derive):
- `libtime.Duration` is `type Duration stdtime.Duration`; exported constants include `libtime.Millisecond`, `libtime.Second`. `500 * libtime.Millisecond` is a valid `libtime.Duration`.
- `libtime.WaiterDuration` interface: `Wait(ctx context.Context, duration libtime.Duration) error`. `libtime.NewWaiterDuration()` returns a `WaiterDurationFunc` that selects on `ctx.Done()` and returns `ctx.Err()` on cancellation (so a wait honours shutdown).
- `github.com/bborbe/errors` is imported in this file as `errors`; `glog` is `github.com/golang/glog`.

Coding-plugin docs (in-container paths):
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-context-cancellation-in-loops.md` — non-blocking `ctx.Done()` check at the top of each loop iteration.
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-time-injection.md` — injecting `WaiterDuration` so tests do not sleep.
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-error-wrapping-guide.md` — `bborbe/errors.Wrapf` idioms.
- `/home/node/.claude/plugins/marketplaces/coding/docs/go-glog-guide.md` — `glog.V(n).Infof` logging levels.
</context>

<requirements>
1. In `kafka_consumer-offset-highwater-marks.go`, add a new unexported helper with this exact signature and behaviour:

   ```go
   func highWaterMarksWithRetry(
       ctx context.Context,
       saramaClient sarama.Client,
       topic Topic,
       waiter libtime.WaiterDuration,
   ) (PartitionOffsets, error)
   ```

   Behaviour:
   - Loop `attempt` from `1` to `highWaterMarksMaxAttempts` inclusive.
   - At the top of each iteration, do a non-blocking cancellation check:
     ```go
     select {
     case <-ctx.Done():
         return nil, errors.Wrapf(ctx, ctx.Err(), "highwater marks retry cancelled")
     default:
     }
     ```
   - Call `HighWaterMarks(ctx, saramaClient, topic)`. On success, return the marks and `nil`.
   - On error, save it as `lastErr`. If `!IsTransientBrokerError(err)`, return `nil, err` immediately (non-transient stays fatal).
   - If this was the last attempt (`attempt == highWaterMarksMaxAttempts`), break out of the loop and return `nil, lastErr`.
   - Otherwise log at `glog.V(2)` that the attempt failed transiently and is being retried, including `attempt`, `highWaterMarksMaxAttempts`, the current `delay`, and `err`.
   - Wait with `waiter.Wait(ctx, delay)`; if it returns an error (e.g. `ctx.Err()`), return `nil, errors.Wrapf(ctx, err, "wait before highwater marks retry failed")`.
   - After a successful wait, double `delay` (`delay *= 2`) and cap it at `highWaterMarksRetryMaxDelay`.

2. Add the internal constants (place them next to the helper). Do NOT expose them or add any config knob:

   ```go
   // highWaterMarksMaxAttempts bounds how many times the startup high-water-mark lookup is attempted.
   const highWaterMarksMaxAttempts = 6

   // highWaterMarksRetryBaseDelay is the wait before the second attempt; it doubles each retry.
   const highWaterMarksRetryBaseDelay = 500 * libtime.Millisecond

   // highWaterMarksRetryMaxDelay caps the per-attempt backoff.
   const highWaterMarksRetryMaxDelay = 5 * libtime.Second
   ```

   Initialise the loop's `delay` to `highWaterMarksRetryBaseDelay`.

3. In `createTriggerOffsets`, replace the direct `HighWaterMarks` call:

   ```go
   currentHighWaterMarks, err := HighWaterMarks(ctx, saramaClient, topic)
   ```

   with:

   ```go
   currentHighWaterMarks, err := highWaterMarksWithRetry(ctx, saramaClient, topic, libtime.NewWaiterDuration())
   ```

   Keep the surrounding `if err != nil { return nil, errors.Wrapf(ctx, err, "get highwater marks failed") }` unchanged. Add the import `libtime "github.com/bborbe/time"` to the file. `createTriggerOffsets`'s own signature stays unchanged.

4. Add the `libtime` import to `kafka_consumer-offset-highwater-marks.go`. Do not change `kafka_highwatermarks.go`, `HighWaterMarks`, or `HighWaterMark` — no retry there.

5. Extend `testSaramaClient` in `kafka_consumer-offset_internal_test.go` (minimal, backward-compatible change) so tests can script `GetOffset`:
   - Add a field `getOffsetFn func(topic string, partition int32, time int64) (int64, error)`.
   - Change its `GetOffset` to: if `f.getOffsetFn != nil` return `f.getOffsetFn(topic, partition, time)`; otherwise return `0, nil` (preserves existing tests).

6. Add a new test file `kafka_consumer-offset-highwater-marks_internal_test.go` (`package kafka`, with the standard BSD copyright header for 2026 so `addlicense` is a no-op) containing a counting waiter fake and the retry tests below. Drive `highWaterMarksWithRetry` directly with a `*testSaramaClient{partitions: []int32{0}, getOffsetFn: ...}` — this exercises the REAL `HighWaterMarks` → `HighWaterMark` → `GetOffset` wrapping, which is exactly the production path the classifier must unwrap. All tests use plain `func Test` and `context.Background()` unless noted.

   Counting waiter fake (implements `libtime.WaiterDuration`):
   ```go
   type countingWaiter struct {
       calls int
       err   error
   }

   func (w *countingWaiter) Wait(_ context.Context, _ libtime.Duration) error {
       w.calls++
       return w.err
   }
   ```

   Tests:
   - `TestHighWaterMarksWithRetry_TransientThenSuccess`: `getOffsetFn` returns `(-1, sarama.ErrNotLeaderForPartition)` on the first call and `(42, nil)` on the second (use `atomic` for the counter). Expect: no error, `result[Partition(0)] == Offset(42)`, `GetOffset` called exactly 2 times, `waiter.calls == 1`. This is the core NUKE-DEV-GE regression: a transient leader error is retried and startup proceeds.
   - `TestHighWaterMarksWithRetry_NonTransientFailsImmediately`: `getOffsetFn` always returns `(-1, stderrors.New("boom"))`. Expect: non-nil error, `GetOffset` called exactly 1 time, `waiter.calls == 0`.
   - `TestHighWaterMarksWithRetry_ExhaustsAttempts`: `getOffsetFn` always returns `(-1, sarama.ErrLeaderNotAvailable)`. Expect: non-nil error, `GetOffset` called exactly `highWaterMarksMaxAttempts` times, `waiter.calls == highWaterMarksMaxAttempts-1` (no wait after the final attempt).
   - `TestHighWaterMarksWithRetry_ContextCancelled`: build `ctx, cancel := context.WithCancel(context.Background()); cancel()`, use a `getOffsetFn` that increments a counter, and a `countingWaiter`. Expect: `errors.Is(err, context.Canceled)` is true (import `errors` = `github.com/bborbe/errors`, which exposes `Is`), and `GetOffset` was called 0 times (the top-of-loop check returns before the first lookup).
   Assert exact call counts with `atomic.LoadInt32` where the fake is driven from the retry loop.

7. Add a `## Unreleased` heading at the very top of `CHANGELOG.md` (above `## v1.29.14`) with one entry:
   `- fix: retry the startup highwater-mark lookup with bounded backoff so a transient partition leader election (ErrNotLeaderForPartition / ErrLeaderNotAvailable) no longer fails service startup`

8. Before finishing, re-run `<verification>`, confirm it passes, and walk each requirement above against the diff.
</requirements>

<constraints>
- Do NOT commit — dark-factory handles git.
- Retry ONLY inside `createTriggerOffsets` (via the new helper). Do NOT add retry to `HighWaterMarks`, `HighWaterMark`, or `HighwaterMarkProvider` — their other callers must be unaffected.
- Non-transient errors MUST return immediately (no retry); do not swallow, downgrade, or reclassify them.
- The total wait MUST stay bounded: 6 attempts, base 500ms doubling capped at 5s. Do not make it unbounded and do not add a config field/option for it.
- Honour context cancellation both between attempts (top-of-loop check) and during the wait (via `waiter.Wait`).
- Do NOT add a metric or new log level; one `glog.V(2)` retry line is the only new log output.
- Use `github.com/bborbe/errors` for wrapping; never `fmt.Errorf`. Use `libtime` (`github.com/bborbe/time`) for the waiter and durations, not raw `time.Sleep`.
- Do NOT change `createTriggerOffsets`'s signature, `HighWaterMarks`'s signature, or any exported API.
- No new module dependency; `go.mod` and `go.sum` unchanged.
- Internal-package tests use plain `testing.T`, not Ginkgo (see `<context>`); do not add a second `RunSpecs`.
- Existing tests must still pass.
</constraints>

<verification>
Run `ROOTDIR=/workspace make precommit` — must pass (format + lint + generate + test + checks + license).
Run `go test -run 'HighWaterMarksWithRetry' -count=1 .` — must pass.

Both must pass. The `-run` line fails loudly if the new tests are renamed away (a selector that matches nothing exits 0, so this asserts the retry tests actually exist and run).
</verification>

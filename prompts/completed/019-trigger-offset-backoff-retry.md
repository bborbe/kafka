---
status: completed
summary: Added bounded retry with run.Retry to startup trigger-offset computation, extended IsTransientBrokerError with three transient broker error classes, added tests, and updated CHANGELOG.md
execution_id: kafka-trigger-offset-backoff-exec-019-trigger-offset-backoff-retry
dark-factory-version: v0.201.8
created: "2026-12-28T13:56:19Z"
queued: "2026-12-28T13:56:19Z"
started: "2026-12-28T14:01:29Z"
completed: "2026-12-28T14:08:00Z"
---

# Retry the startup trigger-offset computation on transient broker errors

<summary>
- Startup no longer dies because of a single partition-leadership or group-coordinator blip while the consumer is working out where each partition should resume
- Three temporary broker conditions are retried: "not the leader for this partition", "unknown topic or partition", and "consumer group is not coordinated by this broker"
- Only temporary broker conditions are retried; a genuine configuration, permission or data error still fails on the first attempt
- Retries are bounded in both attempt count and total waiting time, so a persistent outage still surfaces an error instead of hanging forever
- The same three conditions are now recognised as temporary everywhere the library classifies broker errors, not only on this new path
- Healthy-broker behaviour is unchanged: one attempt, same offsets, same logs
- No new configuration, metric, marker type or module dependency is introduced
</summary>

<objective>
Make the startup trigger-offset computation survive transient broker errors — `sarama.ErrNotLeaderForPartition`, `sarama.ErrUnknownTopicOrPartition` and `sarama.ErrNotCoordinatorForConsumer` — during a broker restart or leadership change by retrying the computation with bounded backoff, so the consuming service no longer exits at startup on a single transient blip.
</objective>

<context>
No `CLAUDE.md` exists in this repo. Read `README.md` and `docs/dod.md` for conventions. Note that `docs/dod.md`'s "Tests use Ginkgo/Gomega conventions" line is stale for the internal test package: `kafka_suite_test.go` holds the single permitted `RunSpecs`, so tests in `package kafka` use plain `func Test`. Do not "correct" the new tests to Ginkgo.

Read these files before writing code — they define the exact code you are changing:

- `kafka_consumer-offset.go` — `IsTransientBrokerError(err error) bool` is the existing transient classifier: it resolves `errors.Cause(err)` and tests it against `io.EOF`, `io.ErrUnexpectedEOF`, `syscall.ECONNREFUSED`, `syscall.ECONNRESET`, `syscall.EPIPE`, `sarama.ErrBrokerNotAvailable` and network timeouts using `errors.Is`/`errors.As`. Its only consumer today is `handleConsumerError`, which wraps a matching error in `*transientError` so a downstream reporter can suppress it.
- `kafka_consumer-offset-highwater-marks.go` — `createTriggerOffsets(ctx, saramaClient, topic, offsetManager) (map[Partition]Offset, error)` performs the three broker reads (`HighWaterMarks`, `ConsumerGroupOffsets`, `GetRealOffset`) and combines them with `combineConsumerGroupAndHighwaterMark`. Its only call site is inside the `ConsumerFunc` closure returned by `NewOffsetConsumerHighwaterMarksBatchWithProvider`. `combineConsumerGroupAndHighwaterMark` skips a partition whose stored offset is at or beyond the highwater mark — leave that logic untouched.
- `kafka_highwatermarks.go` — `HighWaterMarks` loops every partition calling `HighWaterMark` → `sarama.Client.GetOffset`. This is where `ErrNotLeaderForPartition` surfaces today and aborts startup. Do not change these functions.
- `kafka_consumer-group-offset.go` and `kafka_offset.go` — the other two reads in the retried unit; both are idempotent. `ConsumerGroupOffsets` calls `offsetManager.NextOffset`, where `ErrNotCoordinatorForConsumer` can surface.
- `kafka_consumer-offset_internal_test.go` — the in-package fakes `testSaramaClient` (minimal `SaramaClient`; `Partitions` returns `f.partitions`, `GetOffset` currently returns `(0, nil)`) and `fakeOffsetManager` (`nextOffset` field), plus the plain-`func Test` style and the `TestConsume_TransientBrokerErrorSatisfiesMarker` table.
- `kafka_consumer-offset-highwater-marks_internal_test.go` — already exists in `package kafka` (BSD license header, plain `testing.T`) and holds `TestCombineConsumerGroupAndHighwaterMark`; add the new `TestCreateTriggerOffsets_*` tests to this file without removing or modifying that existing test.
- `github.com/bborbe/run` — already required in `go.mod`. Inspect the helper you must reuse with `go doc github.com/bborbe/run Retry` and `go doc github.com/bborbe/run Backoff`. `run.Retry(backoff Backoff, fn Func) Func` returns a `run.Func` (`func(context.Context) error`); `Backoff` has `Delay time.Duration`, `Factor float64`, `Retries int`, `IsRetryAble func(error) bool`. Its wait formula is `Delay + Delay*Factor*(attempt-1)`, and the waiter respects context cancellation.

Coding conventions: `/home/node/.claude/plugins/marketplaces/coding/docs/go-error-wrapping-guide.md`, `/home/node/.claude/plugins/marketplaces/coding/docs/go-context-cancellation-in-loops.md` and `/home/node/.claude/plugins/marketplaces/coding/docs/go-testing-guide.md`.
</context>

<requirements>
1. In `kafka_consumer-offset.go`, extend `IsTransientBrokerError` so `sarama.ErrNotLeaderForPartition`, `sarama.ErrUnknownTopicOrPartition` and `sarama.ErrNotCoordinatorForConsumer` are classified transient. Keep the existing implementation shape: resolve the wrapped cause with `errors.Cause` and test membership with `errors.Is`; append `|| errors.Is(cause, sarama.ErrNotLeaderForPartition) || errors.Is(cause, sarama.ErrUnknownTopicOrPartition) || errors.Is(cause, sarama.ErrNotCoordinatorForConsumer)` to the existing chain. Update the GoDoc comment above the function to name these conditions alongside the existing ones. Do not change the signature, do not remove or reorder existing conditions, and do not add any other sarama error to the list.

2. In `kafka_consumer-offset-highwater-marks.go`, add a package-level backoff configuration for the startup trigger-offset computation, with this shape:

```go
// triggerOffsetsBackoff bounds retries of the startup trigger-offset computation.
// Transient broker errors (for example ErrNotLeaderForPartition during a broker
// restart) are retried; every other error fails on the first attempt.
var triggerOffsetsBackoff = run.Backoff{
	Delay:       time.Second,
	Factor:      2,
	Retries:     5,
	IsRetryAble: IsTransientBrokerError,
}
```

This uses `github.com/bborbe/run`, already required by `go.mod`. Add the `time` import to the file's import block. With these values `run.Retry` waits 1s, 3s, 5s, 7s, 9s (25s total, 6 attempts) before returning the last error — the schedule is linear (`Delay + Delay*Factor*(attempt-1)`), not exponential.

3. Change `createTriggerOffsets` in the same file to take a `backoff run.Backoff` as its last parameter and run its existing body through `run.Retry`, following this contract:

```go
func createTriggerOffsets(
	ctx context.Context,
	saramaClient sarama.Client,
	topic Topic,
	offsetManager OffsetManager,
	backoff run.Backoff,
) (map[Partition]Offset, error) {
	var triggerOffsets map[Partition]Offset
	err := run.Retry(backoff, func(ctx context.Context) error {
		// existing body: HighWaterMarks -> ConsumerGroupOffsets -> GetRealOffset
		// -> combineConsumerGroupAndHighwaterMark; assign to triggerOffsets and
		// return the existing errors.Wrapf values unchanged.
		return nil
	})(ctx)
	if err != nil {
		return nil, err
	}
	return triggerOffsets, nil
}
```

Replace the placeholder `return nil` in the sketch with the moved body: the closure must assign `triggerOffsets` before returning nil on success and return the existing wrapped errors unchanged on failure. The retried unit is the whole computation — all three broker reads are idempotent reads, so re-running them from the first partition is safe. Preserve the body's current order, its existing `errors.Wrapf` messages (`get highwater marks failed`, `get consumer group offsets failed`), and its existing `glog.V(2)` lines. Return the error produced by `run.Retry` unchanged; the caller already wraps it with `create trigger offsets failed`. Note that `run.Retry` wraps the final error (`error is not retryable` / `reached try counter(5)`), so the error string on the failure path changes — that is expected. Do not retry individual partitions inside `HighWaterMarks`, and do not change `HighWaterMarks`, `HighWaterMark`, or `NewHighwaterMarkProvider`.

4. Update the single call site in `NewOffsetConsumerHighwaterMarksBatchWithProvider` (inside the `ConsumerFunc` closure) to pass `triggerOffsetsBackoff` as the new last argument. Confirm with `grep -rn 'createTriggerOffsets(' .` that no other call site exists before finishing.

5. Add `TestIsTransientBrokerError` to `kafka_consumer-offset_internal_test.go`, next to `TestIsOffsetOutOfRange`, in the existing plain `func Test` style. Make it table-driven and cover:
   - `sarama.ErrNotLeaderForPartition` → true (new)
   - `sarama.ErrUnknownTopicOrPartition` → true (new)
   - `sarama.ErrNotCoordinatorForConsumer` → true (new)
   - each of the three wrapped with `errors.Wrapf(context.Background(), <err>, "wrapped")` → true (proves the wrapped cause is classified — the shape the retry path sees)
   - `sarama.ErrBrokerNotAvailable` → true (regression)
   - `io.EOF` → true (regression)
   - `sarama.ErrOffsetOutOfRange` → false
   - `stderrors.New("boom")` → false
   - `nil` → false

6. Add three cases to the table in `TestConsume_TransientBrokerErrorSatisfiesMarker`:
   - `{name: "not leader for partition", err: sarama.ErrNotLeaderForPartition, transient: true}`
   - `{name: "unknown topic or partition", err: sarama.ErrUnknownTopicOrPartition, transient: true}`
   - `{name: "not coordinator for consumer", err: sarama.ErrNotCoordinatorForConsumer, transient: true}`

   This is the classifier's second consumer; it proves the new classification reaches the consumer error marker, not only the new retry path. Do not change that test's structure or its other cases.

7. Extend `testSaramaClient` in `kafka_consumer-offset_internal_test.go` with four fields and replace its `GetOffset` method so tests can script broker errors:
   - `getOffset int64` — value returned on a successful call (zero value preserves today's `0`)
   - `getOffsetErr error` — when non-nil, returned on every call (persistent failure)
   - `getOffsetErrors []error` — a queue; when non-empty, each call consumes and returns the first entry (scripted fail-then-succeed)
   - `getOffsetCalls int` — incremented at the top of every `GetOffset` call

   Precedence: return `getOffsetErr` if non-nil; otherwise pop `getOffsetErrors` if non-empty; otherwise return `(getOffset, nil)`. Keep the zero-value behaviour identical to today so the other tests using this fake are unaffected.

8. Extend the existing `kafka_consumer-offset-highwater-marks_internal_test.go` in `package kafka` (it already exists with the BSD license header and holds `TestCombineConsumerGroupAndHighwaterMark` — keep that test and the license header intact) with the tests below, using plain `testing.T` and no new Ginkgo suite. Reuse `testSaramaClient` and `fakeOffsetManager`. In every test, copy the production backoff and zero its delay so the test does not sleep:

```go
backoff := triggerOffsetsBackoff
backoff.Delay = 0
```

   The file currently imports only `testing` and `sarama`; add `context` and `stderrors "errors"` to its import block for these tests. Always set `partitions: []int32{0}` on the fake client (an empty partition list would skip `GetOffset` entirely) and set `fakeOffsetManager.nextOffset` to a non-negative value such as `Offset(5)` so `GetRealOffset` issues no extra `GetOffset` calls — that keeps `getOffsetCalls` a clean attempt counter. Add these tests:
   - `TestCreateTriggerOffsets_RetriesEachTransientErrorClass`: a table with one row per new error class — `sarama.ErrNotLeaderForPartition`, `sarama.ErrUnknownTopicOrPartition`, `sarama.ErrNotCoordinatorForConsumer` — each scripted as `getOffsetErrors: []error{<err>}`, `getOffset: 10`; expect nil error, `getOffsetCalls == 2`, and result `map[Partition]Offset{0: 9}` (high-water mark 10, consumer-group offset 5 → 10-1). This proves every error class named in the objective is retried, not only the leadership error.
   - `TestCreateTriggerOffsets_ExhaustsRetriesOnPersistentTransientError`: `getOffsetErr: sarama.ErrNotLeaderForPartition`, and set `backoff.Retries = 2`; expect a non-nil error, `getOffsetCalls == 3`, and `IsTransientBrokerError(err)` true (the exhausted error still carries the transient cause through the chain).
   - `TestCreateTriggerOffsets_DoesNotRetryNonTransientError`: `getOffsetErr: stderrors.New("boom")`; expect a non-nil error and `getOffsetCalls == 1`.
   - `TestCreateTriggerOffsets_SucceedsFirstAttempt`: no scripted errors, `getOffset: 10`; expect nil error, `getOffsetCalls == 1`, and result `map[Partition]Offset{0: 9}`.
   - `TestCreateTriggerOffsets_RetriesOffsetManagerCoordinatorError`: `fakeOffsetManager.nextOffsetErr = sarama.ErrNotCoordinatorForConsumer`, `backoff.Retries = 1`, `getOffset: 10`; expect a non-nil error and `getOffsetCalls == 2` (the coordinator error surfaces from `ConsumerGroupOffsets` → `offsetManager.NextOffset`, not from `GetOffset`, so this proves that path is retried too).

9. In `CHANGELOG.md`, add a new `## Unreleased` heading directly above the highest existing version heading (`## v1.30.8`) — immediately after the SemVer preamble block, never above or inside the `# Changelog` header block — with one entry:
   `- fix: Retry the startup trigger-offset computation with bounded backoff on transient broker errors (not leader for partition, unknown topic or partition, not coordinator for consumer)`

10. Before you finish, re-run `<verification>`, confirm it passes, and walk each requirement above against the diff.
</requirements>

<constraints>
- Do NOT commit — dark-factory handles git.
- Do NOT add a configuration knob, a metrics counter, or a disable switch — the retry policy is a fixed package-level value.
- Do NOT add a `Transient()` marker to the returned error; the internal bounded retry is the chosen fix.
- Do NOT change the signature or behaviour of `HighWaterMarks`, `HighWaterMark`, or `NewHighwaterMarkProvider`.
- Do NOT touch the offset-out-of-range, corruption-skip, or closed-partition-consumer recovery paths.
- Do NOT change `combineConsumerGroupAndHighwaterMark` or its caught-up skip.
- Do NOT add a new module dependency; `github.com/bborbe/run` is already required.
- Do NOT add a second Ginkgo `RunSpecs`; tests in `package kafka` use plain `testing.T`.
- Existing tests must still pass.
- No `//nolint` without an explanation.
</constraints>

<verification>
ROOTDIR=/workspace make precommit
go test -run 'TestIsTransientBrokerError|TestCreateTriggerOffsets|TestConsume_TransientBrokerErrorSatisfiesMarker' -count=1 .
grep -q 'func TestIsTransientBrokerError' kafka_consumer-offset_internal_test.go
grep -q 'func TestCreateTriggerOffsets_' kafka_consumer-offset-highwater-marks_internal_test.go
awk '/^## /{sec=$0} /Retry the startup trigger-offset computation/{print sec}' CHANGELOG.md | grep -qx '## Unreleased'

All commands must pass. `make precommit` must exit 0. Note: `go test -run <regex>` exits 0 with `[no tests to run]` when the regex matches nothing, so the `go test -run` line alone does not fail on a renamed test; the two `grep -q` lines make a renamed or missing evidence test fail loudly.
</verification>

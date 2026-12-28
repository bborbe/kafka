---
status: completed
summary: Added kafka_consumer_offset_trigger_pending{topic} gauge, wired increment/decrement into NewOffsetTriggerMessageHandler, added three internal tests, and documented the change in CHANGELOG.md
execution_id: kafka-trigger-pending-exec-020-offset-trigger-pending-metric
dark-factory-version: v0.201.8
created: "2026-12-28T15:15:49Z"
queued: "2026-12-28T15:15:49Z"
started: "2026-12-28T15:17:48Z"
completed: "2026-12-28T15:23:08Z"
---

# Publish a pending gauge for the offset trigger

<summary>
- The shared offset trigger now reports whether it has fired yet as a Prometheus gauge
- The gauge carries the topic the trigger waits for, so an alert can name it
- The gauge starts at 1 when the trigger handler is created and drops to 0 when the trigger fires
- Every service that uses the offset trigger gets the gauge without its own change
- Multiple triggers on the same topic are counted, not overwritten
- Existing consumers and trigger behaviour are unchanged
- A test proves the gauge reads 1 before the highwater mark is reached and 0 after
- The change is documented in the changelog
</summary>

<objective>
Expose the startup offset trigger's pending state as `kafka_consumer_offset_trigger_pending{topic}` so that a trading service whose startup trigger has not fired can be alerted on, with the service (from the scrape's `app` label) and the topic it waits for.
</objective>

<context>
No `CLAUDE.md` exists in this repo. Read `README.md` and `docs/dod.md` for conventions. Note that `docs/dod.md`'s "Tests use Ginkgo/Gomega conventions" line is stale for the internal test package: the existing internal test files (`kafka_metrics_internal_test.go`, `kafka_consumer-error-class_internal_test.go`) use plain `func Test` in `package kafka` (`kafka_suite_test.go` is `package kafka_test`) — do not "correct" the new tests to Ginkgo.
Read `kafka_message-handler-offset-trigger.go` — `NewOffsetTriggerMessageHandler` builds the message handler that calls `trigger.Fire()` once every partition reaches its trigger offset; this is the only place the trigger's state is known.
Read `kafka_metrics.go` — the consumer metrics are package-level `prometheus.NewGaugeVec` values (the message-handler and producer duration metrics are `HistogramVec`s) registered in `init()` with `prometheus.MustRegister`, namespace `metricsNamespace` ("kafka"), and a `topic` label (`consumerCurrentOffset` and `consumerHighWaterMarkOffset` are the closest exemplars).
Read `kafka_metrics_internal_test.go` — `testutil.ToFloat64` is the existing way to read a package-level gauge in a test, and `TestConsumerErrorCounterLabelSet` shows the registry-gather assertion for a metric's exported name and label set.
Read `/home/node/.claude/plugins/marketplaces/coding/docs/go-prometheus-metrics-guide.md` — metric-type choice, naming, label consistency and Help-string rules.
Read `kafka_message-handler-offset-trigger_test.go` — the Ginkgo/Gomega test for this handler.
</context>

<requirements>
1. In `kafka_metrics.go`, add a gauge vec `consumerOffsetTriggerPending`:
   - `Namespace: metricsNamespace`, `Subsystem: "consumer"`, `Name: "offset_trigger_pending"`
   - `Help: "Offset triggers created but not yet fired, by topic"`
   - label `topic` (`[]string{"topic"}`)
   - register it in the `init()` `prometheus.MustRegister(...)` list alongside the other consumer metrics.
2. In `kafka_message-handler-offset-trigger.go`, in `NewOffsetTriggerMessageHandler`, immediately before `go func() {`, increment `consumerOffsetTriggerPending` for the topic by 1 (`Add(1)` with the `topic` label set to `topic.String()`); in the goroutine, immediately before `trigger.Fire()`, decrement the same series by 1 (`Add(-1)`). Decrement BEFORE `trigger.Fire()`, not after: `Fire()` closes the `Done()` channel, so an `Add(-1)` placed after it races the test that waits on `<-trigger.Done()` and then reads the gauge (the test goroutine can observe the close before the decrement runs). With the decrement before `Fire()`, `<-trigger.Done()` returning guarantees the gauge already reads 0.
   - Use `Add(1)` / `Add(-1)` (not `Set(1)` / `Set(0)`) so two triggers on the same topic in one process are counted rather than overwritten.
   - When `triggerOffsets` is empty the goroutine fires immediately: the gauge goes 1 → 0 in the same call, which is correct.
   - Keep the existing log lines and firing behaviour unchanged.
3. Add tests in `package kafka` (plain `testing.T`, following `kafka_metrics_internal_test.go`; do not use Ginkgo — `kafka_suite_test.go` holds the single `RunSpecs`) in a new file `kafka_message-handler-offset-trigger_internal_test.go`. Use a topic name unique to each test so other tests cannot collide with it.
   a. `TestOffsetTriggerPendingGauge` — behaviour test: create `trigger := run.NewTrigger()` (`github.com/bborbe/run`, as in `kafka_message-handler-offset-trigger_test.go`), construct `NewOffsetTriggerMessageHandler` with `PartitionOffsets{0: 5}` for a unique topic, assert `testutil.ToFloat64(consumerOffsetTriggerPending.With(prometheus.Labels{"topic": topic.String()}))` reads 1, then send the message at the trigger offset (`if err := handler.ConsumeMessage(ctx, &sarama.ConsumerMessage{Partition: 0, Offset: 5}); err != nil { t.Fatalf(...) }`, matching the `PartitionOffsets` entry), wait for the trigger to fire (`select` on `<-trigger.Done()` with a short `time.After` timeout, failing the test on timeout), and assert the gauge reads 0.
   b. `TestOffsetTriggerPendingMetricContract` — registry contract test, following `TestConsumerErrorCounterLabelSet` in `kafka_metrics_internal_test.go`: construct `NewOffsetTriggerMessageHandler` for a unique topic with a non-empty `PartitionOffsets`, gather `prometheus.DefaultGatherer.Gather()` and assert a metric family named exactly `kafka_consumer_offset_trigger_pending` exists, every series in the family carries exactly the label names `["topic"]`, and the series whose `topic` label equals the test topic has sample value 1. Do NOT assert the family contains exactly one series: `TestOffsetTriggerPendingGauge` runs earlier in the same package and leaves a series for its own topic, and the Ginkgo `TestSuite` runs later in the same test binary — locate the test topic's series by its `topic` label instead of assuming a single series. A `testutil.ToFloat64` read alone passes even when the metric is misnamed or never registered — the metric name and label are the contract the alert depends on.
   c. `TestOffsetTriggerPendingCountsMultipleHandlers` — counting test for requirement 2: construct two handlers for the same unique topic with `PartitionOffsets{0: 5}`, assert the gauge reads 2, send the trigger message to the first handler, wait for its trigger, assert the gauge reads 1, then fire the second and assert the gauge reads 0. A `Set(1)`/`Set(0)` implementation must fail this test.
4. In `CHANGELOG.md`, add a new `## Unreleased` heading directly above the highest existing version heading (`## v1.30.9`) — immediately after the SemVer preamble block, never above or inside the `# Changelog` header block — with one entry: `- feat: add kafka_consumer_offset_trigger_pending{topic} gauge to the offset trigger`.
5. Before finishing, re-run `<verification>` and confirm it passes; walk each requirement above against the change.
</requirements>

<constraints>
- Do NOT commit — dark-factory handles git
- Existing tests must still pass
- Do not change the trigger firing semantics or the `NewOffsetTriggerMessageHandler` signature
- The gauge is handler-created count minus trigger-fired count: a handler whose consumer stops before the trigger fires leaves the series elevated for the rest of the process lifetime (another handler construction on the same topic adds another +1). Accept this for now — do not add a lifecycle/cancel hook or a `Set(0)` reset.
- Do not add a new dependency; `github.com/prometheus/client_golang/prometheus` and `.../prometheus/testutil` are already used
- No `//nolint` without an explanation
- No absolute paths — all paths relative or using standard lib
</constraints>

<verification>
ROOTDIR=/workspace make precommit
go test -mod=mod -run 'TestOffsetTriggerPending' -count=1 .
grep -q 'offset_trigger_pending' kafka_metrics.go
grep -q 'func TestOffsetTriggerPending' kafka_message-handler-offset-trigger_internal_test.go
awk '/^## /{sec=$0} /kafka_consumer_offset_trigger_pending/{print sec}' CHANGELOG.md | grep -qx '## Unreleased'

All commands must pass. `make precommit` must exit 0. Note: `go test -run <regex>` exits 0 with `[no tests to run]` when the regex matches nothing, so the `grep -q` lines make a renamed or missing evidence test fail loudly.
</verification>

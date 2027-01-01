# Changelog

All notable changes to this project will be documented in this file.

Please choose versions by [Semantic Versioning](http://semver.org/).

* MAJOR version when you make incompatible API changes,
* MINOR version when you add functionality in a backwards-compatible manner, and
* PATCH version when you make backwards-compatible bug fixes.

## Unreleased

- chore: update github.com/bborbe/collection to v1.21.12, github.com/bborbe/errors to v1.7.5, github.com/bborbe/http to v1.29.3, github.com/bborbe/kv to v1.21.34, github.com/bborbe/log to v1.7.13, github.com/bborbe/parse to v1.12.12, github.com/bborbe/run to v1.13.3, github.com/bborbe/time to v1.27.33, github.com/bborbe/validation to v1.5.16, github.com/onsi/ginkgo/v2 to v2.41.1, github.com/onsi/gomega to v1.47.7

## v1.31.0

- feat: add kafka_consumer_offset_trigger_pending{topic} gauge to the offset trigger

## v1.30.9

- fix: Retry the startup trigger-offset computation with bounded backoff on transient broker errors (not leader for partition, unknown topic or partition, not coordinator for consumer)

## v1.30.8

- fix: treat a stored consumer offset at or beyond the highwater mark as caught up in `combineConsumerGroupAndHighwaterMark`, so the offset trigger fires at startup instead of waiting for a message on an idle topic after an out-of-range fallback to newest

## v1.30.7

- chore: update go module dependencies

## v1.30.6

- chore: update Go to 1.27.5 and github.com/bborbe/collection to v1.21.10, github.com/bborbe/errors to v1.7.2, github.com/bborbe/http to v1.29.0, github.com/bborbe/kv to v1.21.32, github.com/bborbe/log to v1.7.11, github.com/bborbe/parse to v1.12.10, github.com/bborbe/run to v1.13.1, github.com/bborbe/time to v1.27.31, github.com/bborbe/validation to v1.5.13, github.com/onsi/ginkgo/v2 to v2.36.0, github.com/onsi/gomega to v1.45.0

## v1.30.5

- chore: update github.com/bborbe/http to v1.28.2, github.com/bborbe/parse to v1.12.9, github.com/bborbe/time to v1.27.30, github.com/onsi/ginkgo/v2 to v2.35.0

## v1.30.4

- chore: update github.com/IBM/sarama to v1.62.0, github.com/bborbe/collection to v1.21.9, github.com/bborbe/errors to v1.7.1, github.com/bborbe/http to v1.28.0, github.com/bborbe/kv to v1.21.31, github.com/bborbe/log to v1.7.10, github.com/bborbe/parse to v1.12.8, github.com/bborbe/run to v1.13.0, github.com/bborbe/time to v1.27.29, github.com/bborbe/validation to v1.5.12

## v1.30.3

- fix: Treat a broker network timeout (i/o timeout, connection timed out) as a transient broker-unreachable error so a consumer no longer reports it to Sentry on every retry during a broker outage

## v1.30.2

- chore: remove stale vulnerability ignore IDs that no longer apply

## v1.30.1

- fix: Persist the resume offset through the OffsetManager when skipping corrupt batches so durable consumers do not re-walk the corrupt range after a restart
- test: Add a two-partition isolation regression test proving one closed partition consumer does not abort the whole consumer
- fix: Treat a closed partition consumer channel as recoverable and recreate the consumer at the last good offset instead of aborting every partition
- fix: Treat a broken pipe (syscall.EPIPE) on a broker write as a transient broker-unreachable error so it no longer aborts the partition
- fix(ci): install Trivy from a `signed-by` keyring instead of the removed `apt-key`. The `Install Trivy` step died with `sudo: 'apt-key': command not found` on the current Ubuntu runner image, failing every PR's required `test` check before any Go code compiled.

## v1.30.0

- feat: add `ClassifyError` with `ErrorClass` values `corruption`, `broker_side` and `other` for consumer error classification
- feat: attach the next-expected offset as error context data on consumer errors in `Consume`
- fix: remove the duplicated `glog.Warningf` from `NewConsumerErrorHandler` so a consumer error is reported once
- feat: add `error_class` label to `kafka_consumer_error_counter` and an `ErrorClass` parameter to `MetricsConsumer.ErrorCounterInc`, fed from `ClassifyError` by the consumer error handler

## v1.29.14

- chore: update Go to 1.27.4 and github.com/bborbe/collection to v1.21.7, github.com/bborbe/kv to v1.21.29, github.com/bborbe/parse to v1.12.7, github.com/bborbe/run to v1.11.11, github.com/bborbe/time to v1.27.28

## v1.29.13

- chore: update github.com/bborbe/collection to v1.21.6, github.com/bborbe/http to v1.26.33, github.com/bborbe/kv to v1.21.28, github.com/bborbe/log to v1.7.8, github.com/bborbe/run to v1.11.10, github.com/bborbe/time to v1.27.26, github.com/bborbe/validation to v1.5.9, github.com/onsi/ginkgo/v2 to v2.34.0

## v1.29.12

- chore: restate the do-not-merge contract in the gate workflow

## v1.29.11

- chore: update github.com/bborbe/collection to v1.21.5, github.com/bborbe/errors to v1.6.6, github.com/bborbe/log to v1.7.6, github.com/bborbe/parse to v1.12.5, github.com/bborbe/time to v1.27.25, github.com/bborbe/validation to v1.5.8

## v1.29.10

- chore: update github.com/bborbe/kv to v1.21.27, github.com/bborbe/run to v1.11.9, github.com/bborbe/time to v1.27.23

## v1.29.9

- chore: update github.com/bborbe/kv to v1.21.26

## v1.29.8

- chore: update github.com/bborbe/kv to v1.21.25, github.com/bborbe/time to v1.27.22

## v1.29.7

- chore: update github.com/bborbe/run to v1.11.8

## v1.29.6

- chore: update github.com/bborbe/kv to v1.21.24

## v1.29.5

- chore: update github.com/bborbe/kv to v1.21.23, github.com/bborbe/time to v1.27.21

## v1.29.4

- chore: update github.com/bborbe/kv to v1.21.22, github.com/bborbe/run to v1.11.7, github.com/bborbe/time to v1.27.20

## v1.29.3

- chore: update github.com/bborbe/http to v1.26.32, github.com/bborbe/kv to v1.21.20, github.com/bborbe/time to v1.27.19

## v1.29.2

- chore: update github.com/bborbe/errors to v1.6.5, github.com/bborbe/run to v1.11.5

## v1.29.1

- chore: update github.com/bborbe/collection to v1.21.4, github.com/bborbe/errors to v1.6.4, github.com/bborbe/http to v1.26.31, github.com/bborbe/run to v1.11.3, github.com/bborbe/validation to v1.5.6

## v1.29.0

- feat: Add NewMessageHandlerBatchFilter, a MessageHandlerBatch decorator that removes messages before the wrapped handler runs so a discarded message never opens a database transaction
- feat: Add opt-in ttl-seek offset manager that starts a partition with no committed offset at the oldest message younger than a caller-supplied TTL

## v1.28.6

- chore: update github.com/bborbe/kv to v1.21.19, github.com/bborbe/log to v1.7.5, github.com/bborbe/time to v1.27.18

## v1.28.5

- chore: update Go to 1.27.3 and github.com/bborbe/collection to v1.21.3, github.com/bborbe/parse to v1.12.4

## v1.28.4

- chore: update github.com/bborbe/time to v1.27.17

## v1.28.3

- chore: update github.com/bborbe/collection to v1.21.2, github.com/bborbe/http to v1.26.30, github.com/bborbe/kv to v1.21.18, github.com/bborbe/log to v1.7.4, github.com/bborbe/parse to v1.12.3, github.com/bborbe/run to v1.11.2, github.com/bborbe/validation to v1.5.5

## v1.28.2

- fix: Treat a closed partition consumer channel as recoverable and recreate the consumer at the last good offset instead of aborting every partition

## v1.28.1

- fix: Close the old partition consumer before probing or reopening the same partition in corrupt-batch skip and offset-out-of-range reset, which previously failed against a real broker with "That topic/partition is already being consumed"

## v1.28.0

- feat: Mark transient broker-unreachable errors returned by the offset consumer with a structural `Transient() bool` marker so reporters can classify them without importing this library

## v1.27.1

- fix: bump `osv-scanner` to v2.6.0 so the Linux vulnerability gates stop failing. v2.3.1 pins `golang.org/x/tools` v0.38.0, whose SSA builder aborts with `unexpected expr: *ast.KeyValueExpr` on the promoted-field composite-literal key Go 1.27 permits in the Linux stdlib, so a repo on the old pin passes locally on darwin and fails only in Linux CI. Where `golang.org/x/net` is older than v0.60.0 it is raised to v0.60.0, clearing `GO-2026-6603/6610/6611/6612/6617`, which fail both `vulncheck` and `trivy`.
## v1.27.0

- Update Go to 1.27.2
- Bump sarama to v1.61.1, boltkv to v1.16.1, collection to v1.21.0, and other bborbe libraries
- Update ginkgo, gomega, prometheus client_golang, and golang.org/x/* dependencies
- Bump golangci-lint to v2.14.0 and add `make fix` target

## v1.26.0

- feat: Add WithAutoResetOffsetOutOfRange functional option to offset consumer to reset and resume on sarama.ErrOffsetOutOfRange instead of erroring

## v1.25.16

- chore: update github.com/bborbe/errors to v1.6.1

## v1.25.15

- chore: update github.com/bborbe/parse to v1.11.3

## v1.25.14

- chore: update Go to 1.27.1 and github.com/bborbe/http to v1.26.26, github.com/bborbe/parse to v1.11.2, github.com/bborbe/time to v1.27.14, github.com/bborbe/validation to v1.5.0

## v1.25.13

- chore: update github.com/bborbe/collection to v1.20.26, github.com/bborbe/kv to v1.21.13, github.com/bborbe/parse to v1.11.1, github.com/bborbe/time to v1.27.12

## v1.25.12

- chore: update github.com/bborbe/run to v1.10.2

## v1.25.11

- chore: update Go to 1.27.0 and github.com/IBM/sarama to v1.60.2, github.com/bborbe/collection to v1.20.25, github.com/bborbe/errors to v1.6.0, github.com/bborbe/http to v1.26.25, github.com/bborbe/kv to v1.21.12, github.com/bborbe/log to v1.6.25, github.com/bborbe/parse to v1.11.0, github.com/bborbe/run to v1.10.1, github.com/bborbe/time to v1.27.11, github.com/bborbe/validation to v1.4.23, github.com/onsi/gomega to v1.43.0

## v1.25.10

- chore: fix gzip encoder test to be robust against equal compressed sizes (BestSpeed/BestCompression can produce equal output under Go 1.27)

## v1.25.9

- chore: Reorder format target so gofmt runs last and bump golangci-lint to v2.13.1 and errcheck to v1.20.0 for Go 1.27 toolchain compatibility

## v1.25.8

- update Go to 1.26.6 and update dependencies (golang.org/x/mod to v0.40.0, GO-2026-6179, GO-2026-6180, CVE-2026-56864, CVE-2026-56865)

## v1.25.7

- fix: measure handler and producer durations with the injectable libtime clock instead of time.Now
- test: add a fake-clock regression spec pinning the measured duration

## v1.25.6

- update Go to 1.26.5 and update dependencies (IBM/sarama, bborbe/*, klauspost/compress, prometheus/*, golang.org/x/*)

## v1.25.5

- Bump `golang.org/x/text` to v0.39.0 (CVE-2026-56852)

## v1.25.4

- update go and dependencies (boltkv, collection, errors, http, kv, log, memorykv, parse, time, math, sentry)
- exclude no-fix advisory GO-2026-5932 (x/crypto/openpgp unmaintained) in osv-scanner and vulncheck

## v1.25.3

- Update bborbe/collection to v1.20.16
- Update bborbe/parse to v1.10.16
- Update bborbe/run to v1.9.30
- Update bborbe/time to v1.27.4
- Update bborbe/validation to v1.4.16
- Update bborbe/math to v1.3.12

## v1.25.2

- Update bborbe/boltkv, collection, errors, kv, log, memorykv, parse, run, time, validation dependencies
- Update bborbe/sentry indirect dependency
- Update go.etcd.io/bbolt and golang.org/x/exp indirect dependencies

## v1.25.1

- update github.com/IBM/sarama v1.50.2 → v1.50.3
- update ginkgo/v2 v2.29.0 → v2.32.0 and gomega v1.41.0 → v1.42.1
- update golang.org/x/* packages (crypto, net, sync, sys, text, tools, mod)
- update prometheus/common, prometheus/procfs, getsentry/sentry-go

## v1.25.0

- add NewDecryptMessageHandlerTx consumer wrapper that decrypts msg.Value via a ValueModifierFunc before delegating to the inner MessageHandlerTx (drop-in for seibert-data/lib-kafka/consumer.NewDecryptMessageHandler, but for the Tx variant + no crypto package dep)
- add NewGzipMessageHandlerTx consumer wrapper that gunzips msg.Value when the GzipHeaderKey marker is present and strips the header (drop-in for seibert-data/lib-kafka/consumer.NewGzipMessageHandler, but for the Tx variant)

## v1.24.0

- add NewSyncProducerGzipValue producer wrapper (drop-in for seibert-data/lib-kafka)
- add NewSyncProducerEncryptValue producer wrapper accepting a ValueModifierFunc (no crypto package dep)
- export GzipHeaderKey / GzipHeaderValue constants + GzipActive / RemoveGzipHeader helpers (wire-compatible with seibert-data/lib-kafka)
- export GzipMaxMsgBytes constant

## v1.23.2

- bump github.com/IBM/sarama v1.50.1 → v1.50.2
- bump github.com/bborbe/http v1.26.12 → v1.26.13
- bump github.com/bborbe/kv v1.21.1 → v1.21.2
- bump github.com/pierrec/lz4/v4 v4.1.26 → v4.1.27

## v1.23.1

- bump go 1.26.3 → 1.26.4
- bump IBM/sarama v1.48.1 → v1.50.1
- bump bborbe/* dependencies to latest
- bump golang.org/x/* and prometheus/* deps
- add cloud.google.com/go v0.26.0 exclude

## v1.23.0

- feat(consumer): add opt-in CRC corruption skip mode to offset consumer via `WithSkipCorruptBatches(bool)` option
- fix(consumer): skipAndAdvance now recreates partition consumer at healthy offset (was closing without recreating)
- fix(consumer): thread ctx through binary search in corruption skip path (was using context.Background)
- fix(consumer): replace fmt.Errorf sentinel with stderrors.New for errSkipCorruptBatch
- fix(consumer): binarySearchEndOfCorruption confirms result with isOffsetGood before returning (was returning unverified offset)
- fix(consumer): skipAndAdvance creates new partition consumer BEFORE closing old one (was closing first, causing nil-consumer panic on create failure)
- fix(consumer): consumeMessages returns accumulated messages before surfacing errSkipCorruptBatch (was silently dropping messages)
- fix(consumer): skip log lines use glog.V(1).Infof instead of Warningf
- fix(consumer): probe timeout in isOffsetGood is now a named constant `probeTimeout`
- test(consumer): add tests for skipAndAdvance error/fallback paths (FindNextHealthyOffset error, CreatePartitionConsumer failure, newOffset<0 to HWM)
- test(consumer): add tests for defaultCorruptionSkipper isOffsetGood (good message, corruption error, non-corruption error propagates)
- test(consumer): add highWaterMarkOffset field to fakePartitionConsumer
- test(consumer): set metrics field in newOffsetConsumerForTest (was nil causing panic on CorruptBatchSkippedCounterInc)

## v1.22.15

- fix(consumer): detect closed errors/messages channels in offsetConsumer.consumeMessages and return an explicit error instead of spinning on nil deliveries

## v1.22.14

- bump github.com/IBM/sarama v1.48.0 -> v1.48.1
- bump github.com/bborbe/http v1.26.11 -> v1.26.12
- bump github.com/bborbe/time v1.25.11 -> v1.27.0
- bump golang.org/x/{crypto,net,sys,text} to latest
- bump github.com/klauspost/compress v1.18.5 -> v1.18.6

## v1.22.13

- bump go 1.26.3
- bump github.com/IBM/sarama v1.48.0
- bump bborbe/* deps
- bump indirect deps (sentry, lz4, golang.org/x/exp)

## v1.22.12

- chore: Migrate to tools.env + Makefile @version pattern; remove tools.go and obsolete replace block. go.mod reduced from 466 to 65 lines.

## v1.22.11

- Update bborbe/* dependencies to latest versions
- Update golangci-lint to v2.11.4
- Update OpenTelemetry to v1.42.0
- Update go directive to 1.26.2
- Update various indirect dependencies

## v1.22.10

- update dependencies (docker, containerd, otel, moby, go-git)

## v1.22.9

- update bborbe/* deps (collection, errors, http, kv, log, parse, run, time, validation)
- update go-modtool to v0.6.0

## v1.22.8

- fix: exclude golangci-lint v1, update memorykv and boltkv deps

## v1.22.7

- chore: verify project health, all tests pass and precommit checks succeed

## v1.22.6

- chore: update dependencies and golangci-lint config
- fix: preallocate error slice in saramaOffsetManager.Close
- fix: suppress prealloc lint warning for PartitionsFromInt32

## v1.22.5

- go mod update

## v1.22.4

- go mod update

## v1.22.3

- Update Go to 1.26.0

## v1.22.2

- Update Go to 1.25.7
- Update bborbe/* dependencies to latest patch versions
- Update testing dependencies (ginkgo v2.28.1, gomega v1.39.1)
- Update golang.org/x/* packages and other indirect dependencies

## v1.22.1

- Update Go to 1.25.5
- Update golang.org/x/crypto to v0.47.0
- Update dependencies

## v1.22.0

- Add `SaramaClientPool` interface with Acquire/Release pattern for connection pooling
- Add `SaramaClientProviderTypePool` provider type with automatic health checks
- Add `DefaultSaramaClientPoolOptions` for default pool configuration
- Add `reusedClient` wrapper to prevent accidental Close() of shared client
- Fix context propagation in pool health checks (accept ctx instead of Background())
- Fix race condition in pool provider with eager initialization
- Add comprehensive test coverage for pool implementation

## v1.21.0

- Add `ResetOffset` method to `OffsetManager` interface for backward offset movement
- Implement `ResetOffset` in all offset manager implementations (sarama, simple, store)
- Update offset manager HTTP handler to call `ResetOffset` before `MarkOffset`
- Add comprehensive GoDoc comments to `OffsetManager` interface methods
- Add counterfeiter mock generation for `OffsetManager` interface
- Add comprehensive test coverage for offset managers (simple, store, sarama, handler)
- Update dependencies (osv-scanner, gosec, anthropic-sdk-go, and others)

## v1.20.1

- Fix type compatibility: change map[string]string to map[string]any in error data

## v1.20.0

- update go and deps

## v1.19.3

- Add `DefaultOffsetStoreBucket` constant for offset store bucket name
- Pre-allocate slices in consumer and partition offset methods for better performance
- Add nolint directives for deprecated `ClosedError` alias and complex consumer logic
- Exclude unparam linter for test files in golangci-lint configuration
- Update Go version to 1.25.4
- Update dependencies (collection, http, run, containerd, sentry-go, and others)
- Improve linter configuration with additional rules and settings

## v1.19.2

- Remove configuration options parameter from `SaramaClientProvider.Client()` method
- Configuration options now set once during provider creation for cleaner API
- Update GoDoc comments to reflect simplified API

## v1.19.1

- Rename `ClosedError` to `ErrClosed` following Go naming conventions (ST1012)
- Add deprecated alias `ClosedError` for backward compatibility
- Update internal usage to use `ErrClosed`

## v1.19.0

- Add `NewSaramaClientProviderExisting` adapter to wrap existing Sarama clients with provider pattern
- Add `NewOffsetConsumerWithProvider` for provider-based offset consumer creation
- Add `NewOffsetConsumerBatchWithProvider` for provider-based batch offset consumer creation
- Add `NewOffsetConsumerHighwaterMarksWithProvider` for provider-based highwater marks consumer creation
- Add `NewOffsetConsumerHighwaterMarksBatchWithProvider` for provider-based batch highwater marks consumer creation
- Add `NewSyncProducerFromSaramaClient` to create producer from existing client
- Add `NewSyncProducerFromSaramaClientProvider` for provider-based producer creation
- Refactor existing consumer constructors to use adapter pattern internally (zero breaking changes)
- Fix missing parameter initialization bug in `NewSaramaClientProviderExisting`
- Add comprehensive GoDoc comments for all new exported functions

## v1.18.0

- Add SaramaClientProvider interface for flexible Sarama client lifecycle management
- Add NewSaramaClientProvider for creating new clients per consumer
- Add ReusedSaramaClientProvider for sharing single client across consumers
- Add comprehensive test coverage for client provider implementations

## v1.17.5

- Fix naming convention for JSON-related types and functions (JsonSender → JSONSender, NewJsonEncoder → NewJSONEncoder)
- Add deprecated aliases for backward compatibility (JsonSender, JsonSenderOptions, NewJsonEncoder)
- Improve error handling in update handler functions
- Add comprehensive test coverage for message handler functions
- Configure golangci-lint to exclude duplicate code warnings in test files

## v1.17.4

- Restore encoding.TextMarshaler support for Broker type
- Restore encoding.TextMarshaler support for Brokers type
- Restore comprehensive test coverage for MarshalText methods

## v1.17.2

- Add encoding.TextMarshaler support for Broker type
- Add encoding.TextMarshaler support for Brokers type
- Add comprehensive test coverage for MarshalText methods

## v1.17.1

- Remove deprecated golang.org/x/lint/golint from tools.go
- Fix README code examples to match actual API signatures
- Update godoc.org badge to pkg.go.dev
- Update Go version from 1.25.2 to 1.25.3
- Add CI badge to README
- Add table of contents to README for better navigation

## v1.17.0

- Add encoding.TextUnmarshaler support for Broker type
- Add encoding.TextUnmarshaler support for Brokers type
- Add comprehensive test coverage for UnmarshalText methods

## v1.16.0

- Add NewGzipEncoder for gzip compression with default compression level
- Add NewGzipEncoderWithLevel for gzip compression with configurable compression levels
- Add GzipDecoder for gzip decompression
- Add comprehensive test coverage for gzip encoder and decoder

## v1.15.0

- Add golangci-lint configuration with multiple linters enabled
- Add tools.go for Go development tool dependency management
- Enhanced Makefile with new security and quality checks (osv-scanner, gosec, trivy)
- Apply consistent code formatting with golines (max line length 100)
- Update development dependencies in go.mod

## v1.14.1

- revert JSONSender back to JsonSender

## v1.14.0

- Add IsBrokenPipeError function for detecting broken pipe network errors
- Add LICENSE file with BSD license
- Update GitHub workflows and CI configuration
- Fix test coverage reporting
- Improve counterfeiter generate comment placement

## v1.13.7

- add tests
- go mod update

## v1.13.6

- log error message in ErrorHandler

## v1.13.5

- change loglevel

## v1.13.4

- add BatchSize.Int64
- go mod update

## v1.13.3

- use mod=mod

## v1.13.2

- add consumer error handler

## v1.13.1

- add topics sort

## v1.13.0

- add SimpleConsumerBatch

## v1.12.3

- add logging

## v1.12.2

- log ConsumerOptions on startup

## v1.12.1

- add ConsumerOptions to OffsetConsumerHighwaterMarks

## v1.12.0

- add ConsumerOptions to OffsetConsumer
- add ConsumerOptions to SimpleConsumer
- allow wait if lag is small

## v1.11.3

- fix NewMessageHandlerBatchDelay

## v1.11.2

- add MessageHandlerBatchDelay

## v1.11.1

- improve logging

## v1.11.0

- remove vendor
- go mod update

## v1.10.5

- add NewSimpleOffsetManager
- go mod update

## v1.10.4

- go mod update

## v1.10.3

- initialize failure_out_of_range_counter metrics
- go mod update

## v1.10.2

- add create partition consumer metrics
- fix syncProducerMetrics

## v1.10.1

- improve logging

## v1.10.0

- add fallbackOffset to OffsetManager, allows initalOffset to be oldest and fallback if outofrange latest

## v1.9.6

- allow close OffsetManager

## v1.9.5

- fix OffsetManagerHandler
- go mod update

## v1.9.4

- allow negative offset in offsetmanager

## v1.9.3

- add ParseTopicsFromString and ParseTopics
- go mod update

## v1.9.2

- SyncProducer connect to host without schema

## v1.9.1

- connect to host without schema

## v1.9.0

- allow JsonSender send to multi topic in one batch

## v1.8.0

- add Schema to Broker (plain + tls)
- add tls support to SaramaClient

## v1.7.2

- add TopicBucketFromStrings -> TopicFromStrings

## v1.7.1

- add TopicBucketFromStrings

## v1.7.0

- add Topic.Validate
- go mod update

## v1.6.8

- add topics

## v1.6.7

- add MessageHandlerBatchMetrics

## v1.6.6

- fix NewSyncProducerNop
- go mod update

## v1.6.5

- add SyncProducerNop
- go mod update

## v1.6.4

- update kafka version to 3.6.0
- go mod update

## v1.6.3

- add UpdateHandlerFilter
- go mod update

## v1.6.2

- flip [OBJECT,KEY] -> [KEY,OBJECT]
- add UpdateHandlerView and UpdateHandlerUpdate

## v1.6.1

- allow string|[]byte as Key

## v1.6.0

- add update handler

## v1.5.3

- fix syncProducer close
- add Sarama SyncProducer mock

## v1.5.2

- offsetStore only returns initial offset on bucket or key not found errors

## v1.5.1

- add SyncProducerWithHeader
- add SyncProducerWithName

## v1.5.0

- add context to SyncProducer send
- add SyncProducerModify
- go mod update

## v1.4.0

- go mod update
- add metrics batch message handler

## v1.3.0

- add syncProducer metrics

## v1.2.2

- rename metrics messageHandler

## v1.2.1

- add messageHandler metrics

## v1.2.0

- add consumer metrics

## v1.1.1

- Fix BatchSize.Int()
- Add BatchSize.Validate()

## v1.1.0

- Add BatchSize type

## v1.0.1

- Fix mocks

## v1.0.0

- Initial Version

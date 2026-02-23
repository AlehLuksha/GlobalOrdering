# Performance tests and infrastructure

## Configuration

Set `ServiceBusConnection` in appsettings.json or environment (and optionally other Benchmark.* keys).

- **InputTopicName** / **InputSubscriptionName** — topic and subscription used by the FnApp (Sessions or ExternalBuffer).
- **InputSubscriptionRequiresSession** — `true` for GlobalOrdering.Sessions, `false` for ExternalBuffer.
- **OutputTopicName** / **OutputSubscriptionName** — where the test receives processed messages.

## Infrastructure

- **Prepare** — creates input and output topics and subscriptions if they do not exist.
- **Cleanup** — deletes both topics (and all their subscriptions).
- **Reset** — Cleanup + short delay + Prepare (clean state for a new run).

## Tests

- `InfrastructureTests.Prepare_CreatesTopicsAndSubscriptions` — ensure entities exist.
- `InfrastructureTests.Cleanup_RemovesTopics` — remove entities.
- `InfrastructureTests.Reset_RemovesAndRecreates` — full reset.
- `OrderedThroughputBenchmark.Send10000Messages_ThenMeasureOutputThroughput` — Prepare + send 10k messages + measure.
- `OrderedThroughputBenchmark.Reset_ThenSend10000Messages_MeasureOutputThroughput` — Reset + same benchmark (clean run).

Run with a FnApp (Sessions or ExternalBuffer) using the same topic/subscription names and the same connection string.

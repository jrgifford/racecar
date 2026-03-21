# Pool Runner: Multi-Consumer-Per-Process for Racecar

## Problem

Each Racecar consumer class requires its own OS process, which means its own Kubernetes deployment with separate YAML configuration. Adding a new consumer requires infrastructure changes (K8s deployment YAML) independent of the code release process, creating operational overhead that scales linearly with the number of consumers.

## Goal

Allow multiple consumer classes to run inside a single process, reducing the number of K8s deployments needed. Follow the Sidekiq model where multiple queues (Kafka topics) run in one process with multiple threads.

## Design Summary

Introduce `Racecar::PoolRunner`, a new runner that manages multiple `Runner` instances in threads within a single process. Each consumer class gets its own thread, its own consumer group, and its own Kafka client — they share only the OS process.

## Configuration

### Ruby DSL (`config/racecar.rb`)

```ruby
Racecar.configure do |config|
  config.pool "user-events" do |pool|
    pool.consumer "UserBanConsumer"
    pool.consumer "EmailConsumer"
  end

  config.pool "audit" do |pool|
    pool.consumer "AuditLogConsumer"
  end
end
```

### CLI

```bash
# Existing single-consumer (unchanged)
racecar UserBanConsumer

# Multiple consumers = ad-hoc pool
racecar UserBanConsumer EmailConsumer AuditLogConsumer

# Named pool from config
racecar --pool user-events
```

### Rules

- A consumer can only belong to one pool (validated at config load time).
- Each consumer retains its own independent `group_id`, subscriptions, and config overrides.
- Pools are optional — single-consumer mode works exactly as today.
- Named pools are defined in config; CLI multi-consumer creates an unnamed/ad-hoc pool.

## Architecture

### PoolRunner Lifecycle

1. `PoolRunner` receives a list of consumer classes.
2. For each consumer class:
   - Instantiates the consumer (`consumer_class.new`).
   - Creates a dedicated `Racecar::Config` copy with that consumer's `group_id` and subscriptions loaded.
   - Wraps a `Runner` instance around it.
3. Starts each `Runner` in its own `Thread`.
4. Main thread monitors all worker threads in a loop.
5. If any thread dies (exception or clean exit), `PoolRunner` tears down all remaining threads and exits the process.

### Signal Handling

- `PoolRunner` owns signal handlers (SIGINT, SIGTERM, SIGQUIT) — not individual `Runner` instances.
- On signal, `PoolRunner` sets a shared shutdown flag.
- Each `Runner` checks the flag in its poll loop and exits gracefully.
- `Runner` is refactored so signal handling can be owned externally.

### Liveness Probe

- Single `LivenessProbe` installed by `PoolRunner`.
- `PoolRunner`'s monitor loop touches the liveness file each iteration (confirming all threads are alive).
- If a thread dies, the file stops being touched, probe fails, K8s restarts the pod.

### Error Handling

- If one consumer crashes, the entire process dies.
- Matches current single-consumer behavior — no partial failure states.
- K8s handles restart via the existing pod restart policy.

### Thread Safety

- Each `Runner` has its own `ConsumerSet`, `Producer`, pause tracking — no shared mutable state.
- Ruby's `Logger` is already thread-safe.
- ActiveSupport::Notifications (instrumentation) is thread-safe.

## Changes to Existing Code

### Runner (`lib/racecar/runner.rb`)

- Extract signal handling into a module so `PoolRunner` can own it instead.
- Add a `stop` method that sets `@running = false`, allowing `PoolRunner` to stop individual runners without signals.
- Remove direct `exit` / `Process.exit` calls — return control to the caller.
- Main loop checks `@running` instead of only responding to signals.

### Config (`lib/racecar/config.rb`)

- Add `pool` DSL method that registers named pools (hash of pool name to array of consumer class names).
- Add validation: no consumer appears in more than one pool.
- `load_consumer_class` stays as-is — `PoolRunner` calls it once per consumer.

### CLI (`lib/racecar/cli.rb`)

- Detect multiple ARGV consumer names — create `PoolRunner` instead of `Runner`.
- Add `--pool` flag to select a named pool from config.
- Single consumer name — existing path (unchanged).

### Racecar Module (`lib/racecar.rb`)

- Extend `Racecar.runner()` factory method or add `Racecar.pool_runner()` — when given multiple processors, return a `PoolRunner`.

### No Changes To

- `Consumer` base class
- `ConsumerSet`
- `ParallelRunner`
- `Producer`
- `RebalanceListener`
- Message processing logic

## Interaction with ParallelRunner

`parallel_workers` is not supported inside pools. If a consumer class sets `parallel_workers > 1` and is part of a pool, a config validation error is raised at startup.

Reasoning: `ParallelRunner` uses `fork`, which would fork the entire pool process including all other consumer threads. Supporting per-consumer parallelism inside a pool would mean threading-within-threading — significant complexity for limited benefit.

The two features are orthogonal: pools for consolidation, `parallel_workers` for scaling a single consumer. Pick one or the other per consumer.

## Backward Compatibility

Fully backward compatible. The single-consumer CLI (`racecar ConsumerName`) works exactly as today. Pools are opt-in.

## Testing Strategy

### Unit Tests

- `PoolRunner` — starts N threads, monitors them, tears down on failure or signal.
- Config pool DSL — registration, validation (no duplicates, no `parallel_workers` in pools).
- CLI — multi-arg parsing, `--pool` flag routing.
- `Runner` refactor — `stop` method, no direct `exit` calls, external shutdown flag.

### Integration Tests

- Pool with 2-3 consumers processing messages from different topics concurrently.
- One consumer crashes — entire process exits.
- Signal handling (SIGTERM) — all consumers shut down gracefully.
- Liveness probe touches file while all consumers are healthy, stops when one dies.
- Config validation rejects consumer in multiple pools.
- Config validation rejects `parallel_workers` inside a pool.
- Single-consumer CLI still works exactly as before (regression).

### Existing Tests

No changes needed to existing test suites. The `Runner` refactor is backward-compatible, validated by existing runner specs passing.

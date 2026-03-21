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
- `PoolRunner` also installs a SIGUSR1 handler that dumps all per-consumer configs (matching the existing single-consumer SIGUSR1 behavior, but for every consumer in the pool).

### Liveness Probe

- `PoolRunner` does NOT use the existing `LivenessProbe` class (which subscribes to `start_main_loop.racecar` notifications). That mechanism would be triggered by any single consumer polling, masking the death of other consumers.
- Instead, `PoolRunner` touches the liveness file directly from its monitor loop, only after confirming all worker threads are alive.
- The liveness file path and max interval settings are read from `Racecar.config` as usual.
- `racecarctl liveness_probe` works unchanged — it just checks the file's mtime.
- On shutdown, `PoolRunner` deletes the liveness file (matching the existing `LivenessProbe` shutdown behavior).
- In single-consumer mode, the existing `LivenessProbe` class continues to work as today.

### Error Handling

- If one consumer crashes, the entire process dies.
- Matches current single-consumer behavior — no partial failure states.
- K8s handles restart via the existing pod restart policy.

### Thread Safety

- Each `Runner` has its own `ConsumerSet`, `Producer`, pause tracking — no shared mutable state.
- Ruby's `Logger` is already thread-safe.
- ActiveSupport::Notifications (instrumentation) is thread-safe.

### Process-Global Singletons in rdkafka

`Rdkafka::Config.logger` and `Rdkafka::Config.statistics_callback` are class-level (process-global) state. Currently, `Runner#initialize` sets both — with multiple runners in one process, the last one to initialize wins.

**Resolution:**
- `Rdkafka::Config.logger`: Set once by `PoolRunner` before starting any threads. All runners share the same logger instance (Ruby's `Logger` is thread-safe). This is already effectively the case today since the config logger is the same across runners.
- `Rdkafka::Config.statistics_callback`: Create a multiplexing callback that `PoolRunner` installs once. It receives stats from all rdkafka clients and routes them to the correct consumer's processor based on the `group.id` in the stats payload. Each `Runner` registers its processor with the multiplexer rather than setting the global callback directly.

### Per-Consumer Configuration

`Racecar.config` is a global singleton, and `Config#load_consumer_class` mutates it in place. With multiple consumers, we need per-consumer config instances.

**Resolution:**
- `PoolRunner` creates a new `Racecar::Config` instance per consumer via `Racecar::Config.new`.
- Base configuration (brokers, SSL, SASL, timeouts, Datadog settings) is copied from the global `Racecar.config` into each per-consumer config.
- `load_consumer_class` is then called on the per-consumer config instance, which sets the consumer-specific values (group_id, subscriptions, max_wait_time, fetch_messages).
- The global `Racecar.config` retains the shared/base settings but is not used directly by any `Runner` in pool mode.
- Each `Runner` receives its per-consumer config instance.

### Monitor Loop

`PoolRunner`'s main thread monitors worker threads by calling `Thread#join(1)` in a round-robin loop (1-second timeout per thread). Each full iteration:
- Checks if all threads are still alive.
- Touches the liveness file if all are healthy.
- If any thread has exited, calls `stop` on all remaining runners, joins them with a 30-second timeout, then exits the process. The 30-second default aligns with the typical K8s `terminationGracePeriodSeconds`.

### Thread Naming and Logging

- Each worker thread is named for observability: `Thread.current.name = "racecar:#{consumer_class.name}"`.
- Each `Runner`'s logger formatter is configured to include the consumer class name or group ID as a prefix tag, so log lines from different consumers are distinguishable.

### Datadog and Process-Global Teardown

`Racecar::Datadog.close` is currently called per-runner on shutdown. In pool mode, this must only happen once after all runners have stopped.

**Resolution:** `Runner` skips Datadog teardown when running inside a `PoolRunner` (controlled by an `owned_shutdown: false` parameter). `PoolRunner` calls `Racecar::Datadog.close` after all threads have joined.

## Changes to Existing Code

### Runner (`lib/racecar/runner.rb`)

- Add `install_signals: true` parameter to `Runner#initialize`. When `false`, the runner does not install signal handlers — `PoolRunner` passes `false`.
- Add `owned_shutdown: true` parameter. When `false`, the runner skips process-global teardown (Datadog close, etc.) — `PoolRunner` handles these.
- Add a `stop` method that sets `@running = false`, allowing `PoolRunner` to stop individual runners without signals.
- Remove direct `exit` / `Process.exit` calls — return control to the caller instead.
- Main loop checks `@running` instead of only responding to signals.
- Do not set `Rdkafka::Config.statistics_callback` directly — accept a callback parameter or skip when running in pool mode.

### Config (`lib/racecar/config.rb`)

- Add `pool` DSL method that registers named pools (hash of pool name to array of consumer class names).
- Add validation: no consumer appears in more than one pool.
- Add validation: consumers in pools cannot have `parallel_workers > 1`.
- Support creating new `Config` instances and copying base settings from the global config.
- `load_consumer_class` stays as-is — `PoolRunner` calls it on per-consumer config instances.

### CLI (`lib/racecar/cli.rb`)

- Detect multiple ARGV consumer names — create `PoolRunner` instead of `Runner`.
- Add `--pool` flag to select a named pool from config.
- Specifying both `--pool` and consumer names on the CLI is a validation error.
- Single consumer name — existing path (unchanged).

### Racecar Module (`lib/racecar.rb`)

- Add `Racecar.pool_runner()` factory method for creating a `PoolRunner` from a list of processors and per-consumer configs.

### No Changes To

- `Consumer` base class
- `ConsumerSet`
- `ParallelRunner` (validation that `parallel_workers` is incompatible with pools happens in `Config`, not in `ParallelRunner` itself)
- `Producer`
- `RebalanceListener`
- Message processing logic

## Interaction with ParallelRunner

`parallel_workers` is not supported inside pools. If a consumer class sets `parallel_workers > 1` and is part of a pool, a config validation error is raised at startup.

Reasoning: `ParallelRunner` uses `fork`, which would fork the entire pool process including all other consumer threads. Supporting per-consumer parallelism inside a pool would mean threading-within-threading — significant complexity for limited benefit.

The two features are orthogonal: pools for consolidation, `parallel_workers` for scaling a single consumer. Pick one or the other per consumer.

## Interaction with Daemonize

`--daemonize` is not supported in pool mode. The daemonize feature writes a PID file named after `group_id`, and a pool has no single `group_id`. If `--daemonize` is used with `--pool` or multiple consumer names, a config validation error is raised at startup.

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

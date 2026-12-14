<p align="center">
  <img src="docs/blockless-logo.png" alt="blockless" width="200">
</p>

<h1 align="center">blockless</h1>

<p align="center"><em>Tame your async — no platform threads were harmed.</em></p>

A tiny Java 21 library for virtual thread concurrency. Two things:

1. **`Blockless.get()`** — wait for async results safely, without entering the future's internals
2. **`Parallel`** — fan out work on virtual threads, collect results, keep your trace context

So you can wait on async results without calling their blocking methods, and your context tags
along for the ride.

Zero dependencies in core. Pluggable context propagation for MDC, gRPC, and OpenTelemetry.

## Quick start

```java
// Wait for a CompletionStage without calling its blocking methods
var result = Blockless.get(CompletableFuture.supplyAsync(() -> "hello"));

// Run a Callable on a virtual thread and get the result
var answer = Blockless.get(() -> expensiveComputation());
```

## Why `Blockless.get()`

`CompletableFuture.join()` parks your thread inside the future's own internals.
If that implementation uses `synchronized` or you're on a platform thread, you
could block or pin.

`Blockless.get()` registers a completion callback and waits on a `CountDownLatch`
through a shared `OutcomeSupplier`. It does not call the future's blocking methods
or create an extra waiting thread. Virtual-thread callers park on the latch;
platform-thread callers block until the outcome is available.

```java
// Wait inside CompletableFuture. May run other pending callbacks on the caller thread.
String result = someFuture.join();

// Wait on a latch released by a completion callback. The wait itself runs no callbacks.
String result = Blockless.get(someFuture);
```

Also works with callables — runs them on a virtual thread and blocks for the result:

```java
var answer = Blockless.get(() -> expensiveComputation());
```

## Why `Parallel`

Services often need to fan out N calls and collect the results. The typical
pattern looks like this:

```java
// Before: manual executor + supplyAsync + semaphore + join
var executor = Executors.newVirtualThreadPerTaskExecutor();
var semaphore = new Semaphore(10);
var futures = ids.stream()
    .map(id -> CompletableFuture.supplyAsync(() -> {
        semaphore.acquireUninterruptibly();
        try { return fetchById(id); }
        finally { semaphore.release(); }
    }, executor))
    .toList();
var results = futures.stream().map(CompletableFuture::join).toList();
```

With blockless:

```java
// After: one line, same behavior
var results = parallel.withMaxConcurrency(10).map(ids, this::fetchById);
```

Each task runs on its own virtual thread. Results stay in input order.
MDC and trace context survive the hop.

### Usage

```java
var parallel = Parallel.create(new Slf4jMdcContextPropagator());

// Map in parallel, results stay in order
List<String> names = parallel.map(userIds, id -> fetchName(id));

// Fire off an async task, get result later
Supplier<String> data = parallel.async(() -> fetchData());

// Build a map in parallel
Map<String, Profile> profiles = parallel.asMap(userIds, id -> loadProfile(id));

// At most 10 active tasks per map()/toEither() call (sliding window); async() is unaffected
var boundedParallel = parallel.withMaxConcurrency(10);
List<String> names = boundedParallel.map(userIds, id -> fetchName(id));

// Cap calls to one external service across ALL requests: share one Semaphore,
// held in a field, e.g. static final Semaphore EXTERNAL_SERVICE_LIMIT = new Semaphore(10);
var externalService = parallel.withSharedLimit(EXTERNAL_SERVICE_LIMIT);
List<String> names = externalService.map(userIds, id -> fetchName(id));

// Per-task timeout — result fails and worker is interrupted at the deadline
var timedParallel = parallel.withTimeout(Duration.ofSeconds(5));
List<String> names = timedParallel.map(userIds, id -> fetchName(id));

// Combines with withMaxConcurrency
var safeParallel = parallel.withMaxConcurrency(10).withTimeout(Duration.ofSeconds(5));

// Collect results without failing fast — failed tasks return Either.fail()
List<Either<String, Throwable>> results = parallel.toEither(ids, id -> riskyFetch(id));
```

`withMaxConcurrency(n)` is a per-call limit for `map()`, `toEither()`, `asMap()` and
`toEitherMap()`: concurrent calls each get their own window, so two simultaneous requests can run
2 × N tasks, and `async()` ignores it. `withSharedLimit` limits every call, thread and `Parallel`
instance that uses the same `Semaphore`, including `async()`. Use it to protect an external service,
and keep the semaphore in a field so it is shared. Combine both for large batches. Don't wait for
tasks that use the same semaphore from inside one of its tasks: if every permit is held by a waiting
task, they deadlock.

Build the limited `Parallel` once at startup and inject it, so every request shares one semaphore and
each test can pass its own:

```java
// At startup: one shared limit for the profile service
var profileParallel = parallel.withSharedLimit(new Semaphore(10)).withMaxConcurrency(10);
var profileService = new ProfileService(profileParallel);

class ProfileService {
  private final Parallel parallel;

  ProfileService(Parallel parallel) {
    this.parallel = parallel;
  }

  Map<String, Profile> loadProfiles(List<String> userIds) {
    return parallel.asMap(userIds, id -> loadProfile(id));
  }
}
```

Each task's worker is started before its timeout is registered. The timeout budget runs from
registration; time queued for a concurrency slot and any delay before registration do not count.
With `withSharedLimit`, the timeout is registered once the task holds its permit, so time spent
waiting for a permit does not count either. The timeout does not bound that wait: if every permit
is held by tasks that ignore interruption, callers block until one of them returns. This is a
per-task timeout, not a deadline from submission or for the whole batch. `map()` throws a wrapped
`TimeoutException`, while `toEither()` collects it as `Either.fail()` and continues processing the
other items.

On failure, `map()` interrupts the other active workers without waiting for their cleanup. A task
that ignores interruption may keep running after its result has timed out or the batch has returned.
Callers own resource allocation and cleanup. Submitted code must handle interruption and resources
being closed after the batch returns or throws.

In bounded batches, timed-out calculations retain their slots until they finish. Queued tasks start
only when a slot becomes available; their progress therefore depends on running calculations
responding to cancellation.

## Context propagation

When you hop to a new thread, thread-local context (MDC trace IDs, gRPC context,
OpenTelemetry spans) is lost. Logs become uncorrelated. Traces break.

`Parallel` handles this automatically — context is captured when you call `map()`/`async()`
and restored in each worker thread. You choose which propagators to wire up:

```java
var parallel = Parallel.create(
    new Slf4jMdcContextPropagator(),
    new GrpcContextPropagator()
);
```

For lower-level use, you can wrap individual tasks:

```java
// Wrap a Callable — MDC comes along
Callable<String> wrapped = CallableContext.wrap(task, new Slf4jMdcContextPropagator());

// Wrap a Runnable
Runnable wrapped = RunnableContext.wrap(task, new Slf4jMdcContextPropagator());

// Wrap an entire ExecutorService
ExecutorService executor = PropagatingExecutorService.wrap(
    Executors.newVirtualThreadPerTaskExecutor(),
    new Slf4jMdcContextPropagator(),
    new GrpcContextPropagator()
);
```

### Available propagators

| Module | Propagates |
|---|---|
| `blockless-context-slf4j` | SLF4J MDC |
| `blockless-context-grpc` | gRPC `Context` |
| `blockless-context-opentelemetry` | OpenTelemetry `Context` |

Framework dependencies are `provided` scope — blockless uses whatever version
your service already has. No version conflicts.

## Modules

| Module | What it does |
|---|---|
| `blockless` | Core utilities: `Blockless`, `Parallel`, context SPI |
| `blockless-context-slf4j` | SLF4J MDC propagation |
| `blockless-context-grpc` | gRPC context propagation |
| `blockless-context-opentelemetry` | OpenTelemetry context propagation |
| `blockless-tests` | Integration tests |

## Requirements

- Java 21+

## License

Apache 2.0

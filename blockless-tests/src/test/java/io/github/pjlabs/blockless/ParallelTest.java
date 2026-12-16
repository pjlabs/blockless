package io.github.pjlabs.blockless;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.pjlabs.blockless.context.slf4j.Slf4jMdcContextPropagator;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

class ParallelTest {

  private Parallel parallel;

  @BeforeEach
  void setUp() {
    MDC.clear();
    parallel = Parallel.create(new Slf4jMdcContextPropagator());
  }

  @AfterEach
  void tearDown() {
    MDC.clear();
  }

  @Test
  void finishedAsyncTaskGivesOutcomeToInterruptedCaller() {
    for (final var p : List.of(parallel, parallel.withTimeout(Duration.ofSeconds(30)))) {
      final var original = new IllegalStateException("broken");
      final var succeeded = p.async(() -> "done");
      final var failed =
          p.<String>async(
              () -> {
                throw original;
              });
      assertEquals("done", succeeded.get());
      assertSame(original, assertThrows(IllegalStateException.class, failed::get));

      try {
        Thread.currentThread().interrupt();
        assertEquals("done", succeeded.get());
        assertSame(original, assertThrows(IllegalStateException.class, failed::get));
        assertTrue(Thread.currentThread().isInterrupted());
      } finally {
        Thread.interrupted();
      }
    }
  }

  @Test
  void preservesOriginalError() {
    for (final var p : List.of(parallel, parallel.withTimeout(Duration.ofSeconds(30)))) {
      final var original = new AssertionError("task failed");
      assertSame(
          original,
          assertThrows(
              AssertionError.class,
              () ->
                  p.async(
                          () -> {
                            throw original;
                          })
                      .get()));
      assertSame(
          original,
          assertThrows(
              AssertionError.class,
              () ->
                  p.map(
                      List.of(1),
                      item -> {
                        throw original;
                      })));
      final var results =
          p.toEither(
              List.of(1),
              item -> {
                throw original;
              });
      assertSame(original, results.get(0).failure());
    }
  }

  @Test
  void mapReturnsResultsInInputOrder() {
    // Items with variable sleep times — results must match input order, not completion order
    final var items = List.of(3, 1, 2);
    final var results =
        parallel.map(
            items,
            i -> {
              try {
                Thread.sleep(i * 20L);
              } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              return i * 10;
            });

    assertEquals(List.of(30, 10, 20), results);
  }

  @Test
  void mapRunsConcurrently() {
    final var maxConcurrent = new AtomicInteger(0);
    final var current = new AtomicInteger(0);

    final var items = List.of(1, 2, 3, 4, 5);
    parallel.map(
        items,
        i -> {
          int c = current.incrementAndGet();
          maxConcurrent.updateAndGet(max -> Math.max(max, c));
          try {
            Thread.sleep(50);
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          current.decrementAndGet();
          return i;
        });

    assertTrue(
        maxConcurrent.get() > 1,
        "expected concurrent execution, but max concurrency was " + maxConcurrent.get());
  }

  @Test
  void mapPropagatesMdc() {
    MDC.put("traceId", "trace-abc");

    final var results = parallel.map(List.of(1, 2, 3), i -> MDC.get("traceId"));

    assertTrue(
        results.stream().allMatch("trace-abc"::equals),
        "all tasks must see the propagated MDC value");
  }

  @Test
  void mapRunsOnVirtualThreads() {
    final var results = parallel.map(List.of(1, 2, 3), i -> Thread.currentThread().isVirtual());

    assertTrue(
        results.stream().allMatch(Boolean::booleanValue), "all tasks must run on virtual threads");
  }

  @Test
  void mapDoesNotAlterCallingThreadMdc() {
    MDC.put("traceId", "parent-value");

    parallel.map(
        List.of(1, 2, 3),
        i -> {
          // Tasks see propagated MDC
          assertEquals("parent-value", MDC.get("traceId"));
          return i;
        });

    assertEquals(
        "parent-value",
        MDC.get("traceId"),
        "calling thread MDC must be unchanged after map completes");
  }

  @Test
  void asyncPropagatesMdc() {
    MDC.put("traceId", "trace-xyz");

    final var supplier = parallel.async(() -> MDC.get("traceId"));
    assertEquals("trace-xyz", supplier.get());
  }

  @Test
  void asyncRunsOnVirtualThread() {
    final var supplier = parallel.async(() -> Thread.currentThread().isVirtual());
    assertTrue(supplier.get());
  }

  @Test
  void asyncStartsOnlyTheWorkerThread() throws Exception {
    final var workerIds = new HashSet<Long>();
    final var startedIds =
        startedVirtualThreadIds(
            () -> {
              for (final var p : List.of(parallel, parallel.withTimeout(Duration.ofSeconds(5)))) {
                for (int i = 0; i < 50; i++) {
                  workerIds.add(p.async(() -> Thread.currentThread().threadId()).get());
                }
              }
            });

    assertEquals(100, workerIds.size());
    assertEquals(
        workerIds, startedIds, "async() must not start virtual threads besides its worker");
  }

  private static Set<Long> startedVirtualThreadIds(Runnable action) throws Exception {
    final var file = Files.createTempFile("virtual-thread-starts", ".jfr");
    try (final var recording = new Recording()) {
      recording.enable("jdk.VirtualThreadStart");
      recording.start();
      action.run();
      recording.stop();
      recording.dump(file);
      return RecordingFile.readAllEvents(file).stream()
          .filter(event -> event.getEventType().getName().equals("jdk.VirtualThreadStart"))
          .map(event -> event.getLong("javaThreadId"))
          .collect(Collectors.toSet());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  void asMapPreservesKeyOrder() {
    final var keys = List.of("c", "a", "b");
    final var result = parallel.asMap(keys, k -> k.toUpperCase());

    assertEquals(
        List.of("c", "a", "b"), List.copyOf(result.keySet()), "keys must preserve iteration order");
    assertEquals("C", result.get("c"));
    assertEquals("A", result.get("a"));
    assertEquals("B", result.get("b"));
  }

  @Test
  void asMapPropagatesMdc() {
    MDC.put("traceId", "trace-map");

    final var result = parallel.asMap(List.of("x", "y"), k -> MDC.get("traceId"));

    assertTrue(
        result.values().stream().allMatch("trace-map"::equals),
        "all asMap tasks must see the propagated MDC value");
  }

  @Test
  void mapHandlesEmptyList() {
    assertEquals(List.of(), parallel.map(List.of(), i -> i));
  }

  @Test
  void mapAllowsNullResults() {
    final var results = parallel.map(List.of(1, 2, 3), i -> i == 2 ? null : i);
    assertEquals(3, results.size());
    assertEquals(1, results.get(0));
    assertNull(results.get(1));
    assertEquals(3, results.get(2));
  }

  @Test
  void asMapHandlesEmptyKeys() {
    assertEquals(0, parallel.asMap(List.of(), k -> k).size());
  }

  @Nested
  class BoundedConcurrency {

    @Test
    void limitsConcurrentTasks() {
      final var boundedParallel =
          Parallel.create(new Slf4jMdcContextPropagator()).withMaxConcurrency(2);
      final var maxConcurrent = new AtomicInteger(0);
      final var current = new AtomicInteger(0);

      boundedParallel.map(
          List.of(1, 2, 3, 4, 5),
          i -> {
            final int c = current.incrementAndGet();
            maxConcurrent.updateAndGet(max -> Math.max(max, c));
            try {
              Thread.sleep(50);
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            current.decrementAndGet();
            return i;
          });

      assertTrue(
          maxConcurrent.get() <= 2, "expected max 2 concurrent, but was " + maxConcurrent.get());
    }

    @Test
    void stillRunsConcurrently() {
      final var boundedParallel =
          Parallel.create(new Slf4jMdcContextPropagator()).withMaxConcurrency(3);
      final var maxConcurrent = new AtomicInteger(0);
      final var current = new AtomicInteger(0);

      boundedParallel.map(
          List.of(1, 2, 3, 4, 5),
          i -> {
            final int c = current.incrementAndGet();
            maxConcurrent.updateAndGet(max -> Math.max(max, c));
            try {
              Thread.sleep(50);
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            current.decrementAndGet();
            return i;
          });

      assertTrue(
          maxConcurrent.get() > 1,
          "expected concurrent execution, but max concurrency was " + maxConcurrent.get());
    }

    @Test
    void preservesResultOrder() {
      final var boundedParallel =
          Parallel.create(new Slf4jMdcContextPropagator()).withMaxConcurrency(2);
      final var results = boundedParallel.map(List.of(3, 1, 2), i -> i * 10);
      assertEquals(List.of(30, 10, 20), results);
    }

    @Test
    void propagatesMdc() {
      MDC.put("traceId", "bounded-trace");
      final var boundedParallel =
          Parallel.create(new Slf4jMdcContextPropagator()).withMaxConcurrency(2);
      final var results = boundedParallel.map(List.of(1, 2, 3), i -> MDC.get("traceId"));
      assertTrue(results.stream().allMatch("bounded-trace"::equals));
    }

    @Test
    void rejectsZeroConcurrency() {
      assertThrows(
          IllegalArgumentException.class,
          () -> Parallel.create(new Slf4jMdcContextPropagator()).withMaxConcurrency(0));
    }

    // The next two tests pin the scope: each call gets its own window, and async() ignores the
    // limit. For a limit across calls, use withSharedLimit. Changing either must be deliberate.
    @Test
    void appliesToEachCallSeparately() throws Exception {
      final var bounded = parallel.withMaxConcurrency(2);
      // Passes only if both calls run their 2 tasks at the same time, 4 in total.
      final var allRunning = new CyclicBarrier(4);
      final var first =
          new FutureTask<>(() -> bounded.map(List.of(1, 2), i -> awaitAll(allRunning, i)));
      final var second =
          new FutureTask<>(() -> bounded.map(List.of(3, 4), i -> awaitAll(allRunning, i)));
      Thread.startVirtualThread(first);
      Thread.startVirtualThread(second);
      assertEquals(List.of(1, 2), first.get(5, TimeUnit.SECONDS));
      assertEquals(List.of(3, 4), second.get(5, TimeUnit.SECONDS));
    }

    @Test
    void doesNotLimitAsync() {
      final var bounded = parallel.withMaxConcurrency(1);
      // Passes only if all 3 async tasks run at the same time.
      final var allRunning = new CyclicBarrier(3);
      final var results =
          IntStream.range(0, 3)
              .mapToObj(i -> bounded.async(() -> awaitAll(allRunning, i)))
              .toList();
      assertEquals(List.of(0, 1, 2), results.stream().map(Supplier::get).toList());
    }

    /** Returns {@code item} once every party has reached {@code barrier}; fails after 3 s. */
    private <T> T awaitAll(CyclicBarrier barrier, T item) {
      try {
        barrier.await(3, TimeUnit.SECONDS);
        return item;
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      } catch (BrokenBarrierException | TimeoutException e) {
        throw new IllegalStateException("tasks did not all run at the same time", e);
      }
    }
  }

  @Nested
  class SlidingWindow {

    @Test
    void limitsAliveVirtualThreads() {
      final var boundedParallel =
          Parallel.create(new Slf4jMdcContextPropagator()).withMaxConcurrency(3);
      final var maxAlive = new AtomicInteger(0);
      final var alive = new AtomicInteger(0);
      final var items = IntStream.rangeClosed(1, 100).boxed().toList();

      boundedParallel.map(
          items,
          i -> {
            final int a = alive.incrementAndGet();
            maxAlive.updateAndGet(max -> Math.max(max, a));
            try {
              Thread.sleep(10);
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            alive.decrementAndGet();
            return i;
          });

      assertTrue(maxAlive.get() <= 3, "expected at most 3 VTs alive, but was " + maxAlive.get());
      assertTrue(
          maxAlive.get() >= 2,
          "expected concurrent execution, but max alive was " + maxAlive.get());
    }

    @Test
    void drainsCompletedTasksOpportunistically() {
      final var boundedParallel =
          Parallel.create(new Slf4jMdcContextPropagator()).withMaxConcurrency(3);
      // First task slow, rest fast — drain should free slots without waiting on each individually
      // 9 items with window=3: without drain, slow task blocks 2 slots idle
      // With drain, fast tasks behind the slow one are collected immediately after the slow one
      final var items = List.of(200, 10, 10, 10, 10, 10, 10, 10, 10);

      final var start = System.nanoTime();
      final var results =
          boundedParallel.map(
              items,
              i -> {
                try {
                  Thread.sleep(i);
                } catch (final InterruptedException e) {
                  Thread.currentThread().interrupt();
                }
                return i;
              });
      final var elapsedMs = (System.nanoTime() - start) / 1_000_000;

      assertEquals(items, results);
      // With window=3 and drain: ~200ms (slow task) + ~30ms (remaining 6 fast tasks in 2 batches)
      // Without drain: ~200ms + ~40ms (each slot freed one-at-a-time)
      // Either way should complete well under 1s
      assertTrue(elapsedMs < 1000, "expected under 1s, but took " + elapsedMs + "ms");
    }

    @Test
    void unboundedLaunchesAllEagerly() {
      final var maxAlive = new AtomicInteger(0);
      final var alive = new AtomicInteger(0);
      final var items = IntStream.rangeClosed(1, 20).boxed().toList();

      parallel.map(
          items,
          i -> {
            final int a = alive.incrementAndGet();
            maxAlive.updateAndGet(max -> Math.max(max, a));
            try {
              Thread.sleep(50);
            } catch (final InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            alive.decrementAndGet();
            return i;
          });

      assertTrue(
          maxAlive.get() > 3,
          "expected many VTs alive without maxConcurrency, but was " + maxAlive.get());
    }
  }

  @Nested
  class Cancellation {

    @Test
    void cancelsRemainingTasksOnFailure() {
      final var boundedParallel =
          Parallel.create(new Slf4jMdcContextPropagator()).withMaxConcurrency(2);
      final var completed = new AtomicInteger(0);
      final var started = new AtomicInteger(0);

      assertThrows(
          RuntimeException.class,
          () ->
              boundedParallel.map(
                  IntStream.rangeClosed(1, 20).boxed().toList(),
                  i -> {
                    started.incrementAndGet();
                    if (i == 1) {
                      throw new IllegalArgumentException("fail on first");
                    }
                    try {
                      Thread.sleep(500);
                    } catch (final InterruptedException e) {
                      Thread.currentThread().interrupt();
                      throw new RuntimeException(e);
                    }
                    completed.incrementAndGet();
                    return i;
                  }));

      assertTrue(
          started.get() < 20,
          "expected sliding window to prevent launching all 20, but started " + started.get());
    }

    @Test
    void toEitherDoesNotCancelOnFailure() {
      final var boundedParallel =
          Parallel.create(new Slf4jMdcContextPropagator()).withMaxConcurrency(3);
      final var completed = new AtomicInteger(0);

      final var eithers =
          boundedParallel.toEither(
              IntStream.rangeClosed(1, 10).boxed().toList(),
              i -> {
                if (i == 3) {
                  throw new IllegalArgumentException("fail on 3");
                }
                completed.incrementAndGet();
                return i * 10;
              });

      assertEquals(10, eithers.size());
      assertEquals(9, completed.get(), "all non-failing tasks must complete");
      assertTrue(eithers.get(2).isFailed());
      assertEquals(9, eithers.stream().filter(Either::isOk).count());
    }
  }

  @Nested
  class Throughput {

    @Test
    void handlesHighItemCountWithSlidingWindow() {
      final var boundedParallel =
          Parallel.create(new Slf4jMdcContextPropagator()).withMaxConcurrency(50);
      final var items = IntStream.rangeClosed(1, 10_000).boxed().toList();
      final var maxAlive = new AtomicInteger(0);
      final var alive = new AtomicInteger(0);

      final var start = System.nanoTime();
      final var results =
          boundedParallel.map(
              items,
              i -> {
                final int a = alive.incrementAndGet();
                maxAlive.updateAndGet(max -> Math.max(max, a));
                alive.decrementAndGet();
                return i * 2;
              });
      final var elapsedMs = (System.nanoTime() - start) / 1_000_000;

      assertEquals(10_000, results.size());
      assertEquals(2, results.get(0));
      assertEquals(20_000, results.get(9_999));
      assertTrue(maxAlive.get() <= 50, "expected at most 50 VTs alive, but was " + maxAlive.get());
      assertTrue(elapsedMs < 10_000, "expected completion under 10s, but took " + elapsedMs + "ms");
    }

    @Test
    void handlesHighItemCountUnbounded() {
      final var items = IntStream.rangeClosed(1, 10_000).boxed().toList();

      final var start = System.nanoTime();
      final var results = parallel.map(items, i -> i * 2);
      final var elapsedMs = (System.nanoTime() - start) / 1_000_000;

      assertEquals(10_000, results.size());
      assertEquals(2, results.get(0));
      assertEquals(20_000, results.get(9_999));
      assertTrue(elapsedMs < 10_000, "expected completion under 10s, but took " + elapsedMs + "ms");
    }

    @Test
    void toEitherHandlesHighItemCount() {
      final var boundedParallel =
          Parallel.create(new Slf4jMdcContextPropagator()).withMaxConcurrency(50);
      final var items = IntStream.rangeClosed(1, 10_000).boxed().toList();

      final var start = System.nanoTime();
      final var results =
          boundedParallel.toEither(
              items,
              i -> {
                if (i % 1000 == 0) {
                  throw new RuntimeException("fail on " + i);
                }
                return i * 2;
              });
      final var elapsedMs = (System.nanoTime() - start) / 1_000_000;

      assertEquals(10_000, results.size());
      assertEquals(10, results.stream().filter(Either::isFailed).count());
      assertEquals(9_990, results.stream().filter(Either::isOk).count());
      assertTrue(elapsedMs < 10_000, "expected completion under 10s, but took " + elapsedMs + "ms");
    }

    @Test
    void propagatesMdcUnderHighItemCount() {
      MDC.put("traceId", "high-throughput-trace");
      final var boundedParallel =
          Parallel.create(new Slf4jMdcContextPropagator()).withMaxConcurrency(50);
      final var items = IntStream.rangeClosed(1, 1_000).boxed().toList();

      final var results = boundedParallel.map(items, i -> MDC.get("traceId"));

      assertTrue(
          results.stream().allMatch("high-throughput-trace"::equals),
          "all 1000 tasks must see propagated MDC");
    }
  }

  @Nested
  class Timeout {

    @Test
    void interruptingAsyncWaiterLeavesWorkerAvailableToOtherCallers() throws Exception {
      for (final var executor : List.of(parallel, parallel.withTimeout(Duration.ofSeconds(30)))) {
        final var started = new CountDownLatch(1);
        final var release = new CountDownLatch(1);
        final var finished = new CountDownLatch(1);
        final var workerInterrupted = new AtomicBoolean();
        final var callerInterrupted = new AtomicBoolean();
        final var supplier =
            executor.async(
                () -> {
                  started.countDown();
                  try {
                    release.await();
                    return "done";
                  } catch (InterruptedException e) {
                    workerInterrupted.set(true);
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                  } finally {
                    finished.countDown();
                  }
                });
        final var waiting =
            new FutureTask<>(
                () -> {
                  try {
                    return supplier.get();
                  } finally {
                    callerInterrupted.set(Thread.currentThread().isInterrupted());
                  }
                });
        final var caller = Thread.startVirtualThread(waiting);
        final var otherWaiting = new FutureTask<>(supplier::get);
        final var otherCaller = Thread.startVirtualThread(otherWaiting);
        try {
          assertTrue(started.await(3, TimeUnit.SECONDS));
          caller.interrupt();

          final var failure =
              assertThrows(ExecutionException.class, () -> waiting.get(3, TimeUnit.SECONDS));
          assertInstanceOf(InterruptedException.class, failure.getCause().getCause());
          assertTrue(callerInterrupted.get());
          assertEquals(1, finished.getCount());

          release.countDown();
          assertEquals("done", otherWaiting.get(3, TimeUnit.SECONDS));
          assertEquals("done", supplier.get());
          assertFalse(workerInterrupted.get());
        } finally {
          release.countDown();
          caller.join(3000);
          otherCaller.join(3000);
          assertFalse(caller.isAlive());
          assertFalse(otherCaller.isAlive());
          assertTrue(finished.await(3, TimeUnit.SECONDS));
        }
      }
    }

    @Test
    void asyncPreservesTaskCompletionException() {
      final var original = new CompletionException(new IllegalArgumentException("task failed"));
      for (final var executor : List.of(parallel, parallel.withTimeout(Duration.ofSeconds(30)))) {
        final var supplier =
            executor.async(
                () -> {
                  throw original;
                });

        assertSame(original, assertThrows(CompletionException.class, supplier::get));
        assertSame(original, assertThrows(CompletionException.class, supplier::get));
      }
    }

    @Test
    void asyncPreservesTaskCancellationException() {
      final var original = new CancellationException("cancelled by task");
      for (final var executor : List.of(parallel, parallel.withTimeout(Duration.ofSeconds(30)))) {
        final var supplier =
            executor.async(
                () -> {
                  throw original;
                });

        assertSame(original, assertThrows(CancellationException.class, supplier::get));
        assertSame(original, assertThrows(CancellationException.class, supplier::get));
      }
    }

    @Test
    void asyncCompletesWhenTaskExceptionToStringThrows() {
      final var original =
          new IllegalStateException() {
            @Override
            public String toString() {
              throw new UnsupportedOperationException("toString");
            }
          };
      final var supplier =
          parallel.async(
              () -> {
                throw original;
              });

      assertTimeoutPreemptively(
          Duration.ofSeconds(3),
          () -> assertSame(original, assertThrows(IllegalStateException.class, supplier::get)));
    }

    @Test
    void timeoutOverflowFailsBeforeTaskStarts() throws InterruptedException {
      final var started = new CountDownLatch(1);
      final var overflowing = parallel.withTimeout(Duration.ofSeconds(Long.MAX_VALUE));

      assertThrows(
          ArithmeticException.class,
          () ->
              overflowing.async(
                  () -> {
                    started.countDown();
                    return "ran";
                  }));
      assertThrows(
          ArithmeticException.class,
          () ->
              overflowing.map(
                  List.of(1),
                  item -> {
                    started.countDown();
                    return item;
                  }));

      assertFalse(started.await(200, TimeUnit.MILLISECONDS), "invalid timeout must not start work");
    }

    @Test
    void mapFailureInterruptsSiblingWorkerWithTimeoutEnabled() throws InterruptedException {
      final var siblingStarted = new CountDownLatch(1);
      final var siblingInterrupted = new CountDownLatch(1);
      final var release = new CountDownLatch(1);
      final var siblingFinished = new CountDownLatch(1);
      final var original = new IllegalArgumentException("failed");
      try {
        final var failure =
            assertTimeoutPreemptively(
                Duration.ofSeconds(3),
                () ->
                    assertThrows(
                        IllegalArgumentException.class,
                        () ->
                            parallel
                                .withMaxConcurrency(2)
                                .withTimeout(Duration.ofSeconds(30))
                                .map(
                                    List.of(1, 2),
                                    i -> {
                                      if (i == 1) {
                                        try {
                                          if (!siblingStarted.await(3, TimeUnit.SECONDS)) {
                                            throw new IllegalStateException(
                                                "sibling did not start");
                                          }
                                        } catch (InterruptedException e) {
                                          throw new RuntimeException(e);
                                        }
                                        throw original;
                                      }
                                      siblingStarted.countDown();
                                      try {
                                        release.await();
                                        return i;
                                      } catch (InterruptedException e) {
                                        siblingInterrupted.countDown();
                                        Thread.currentThread().interrupt();
                                        throw new RuntimeException(e);
                                      } finally {
                                        siblingFinished.countDown();
                                      }
                                    })));
        assertSame(original, failure);
        assertTrue(
            siblingInterrupted.await(3, TimeUnit.SECONDS),
            "map failure must interrupt the actual sibling worker, not just a waiter");
      } finally {
        release.countDown();
        assertTrue(siblingFinished.await(3, TimeUnit.SECONDS));
      }
    }

    @Test
    void timedOutWorkerRetainsSlotUntilItExits() throws Exception {
      final var release = new CountDownLatch(1);
      final var interrupted = new CountDownLatch(1);
      final var nextStarted = new CountDownLatch(1);
      final var active = new AtomicInteger();
      final var maxActive = new AtomicInteger();
      final var batch =
          new FutureTask<>(
              () ->
                  parallel
                      .withMaxConcurrency(1)
                      .withTimeout(Duration.ofMillis(100))
                      .toEither(
                          List.of(1, 2),
                          i -> {
                            maxActive.accumulateAndGet(active.incrementAndGet(), Math::max);
                            try {
                              if (i == 1) {
                                return waitIgnoringInterrupts(release, interrupted);
                              }
                              nextStarted.countDown();
                              return "next";
                            } finally {
                              active.decrementAndGet();
                            }
                          }));
      final var caller = Thread.startVirtualThread(batch);
      try {
        assertTrue(interrupted.await(3, TimeUnit.SECONDS));
        assertFalse(
            nextStarted.await(200, TimeUnit.MILLISECONDS),
            "timeout must not free the worker's concurrency slot");
        assertFalse(batch.isDone(), "queued items still need a worker slot");
        release.countDown();

        final var results = batch.get(3, TimeUnit.SECONDS);
        assertInstanceOf(TimeoutException.class, results.get(0).failure());
        assertEquals("next", results.get(1).result());
        assertEquals(1, maxActive.get());
      } finally {
        release.countDown();
        caller.interrupt();
        caller.join(3000);
        assertFalse(caller.isAlive());
      }
    }

    @Test
    void timedAsyncCapturesAndRestoresContextOnce() {
      final var captures = new AtomicInteger();
      final var attaches = new AtomicInteger();
      final var restores = new AtomicInteger();
      final var propagator =
          new ContextPropagator() {
            @Override
            public Object capture() {
              captures.incrementAndGet();
              return null;
            }

            @Override
            public Object attach(Object captured) {
              attaches.incrementAndGet();
              return null;
            }

            @Override
            public void restore(Object previous) {
              restores.incrementAndGet();
            }
          };

      assertEquals(
          "ok",
          Parallel.create(propagator).withTimeout(Duration.ofSeconds(5)).async(() -> "ok").get());
      assertEquals(1, captures.get());
      assertEquals(1, attaches.get());
      assertEquals(1, restores.get());
    }

    @Test
    void asyncTimesOutEvenWhenTaskIgnoresInterruption() throws InterruptedException {
      final var release = new CountDownLatch(1);
      final var interrupted = new CountDownLatch(1);
      final var finished = new CountDownLatch(1);
      final var supplier =
          parallel
              .withTimeout(Duration.ofMillis(100))
              .async(
                  () -> {
                    try {
                      return waitIgnoringInterrupts(release, interrupted);
                    } finally {
                      finished.countDown();
                    }
                  });

      try {
        final var failure =
            assertTimeoutPreemptively(
                Duration.ofSeconds(3), () -> assertThrows(RuntimeException.class, supplier::get));
        assertInstanceOf(TimeoutException.class, failure.getCause());
        assertTrue(interrupted.await(3, TimeUnit.SECONDS));
        assertEquals(1, finished.getCount(), "caller must return before the task finishes");
      } finally {
        release.countDown();
        assertTrue(finished.await(3, TimeUnit.SECONDS));
      }
    }

    @Test
    void mapTimesOutEvenWhenTaskIgnoresInterruption() {
      final var release = new CountDownLatch(1);
      try {
        final var failure =
            assertTimeoutPreemptively(
                Duration.ofSeconds(3),
                () ->
                    assertThrows(
                        RuntimeException.class,
                        () ->
                            parallel
                                .withTimeout(Duration.ofMillis(100))
                                .map(
                                    List.of(1),
                                    i -> waitIgnoringInterrupts(release, new CountDownLatch(1)))));
        assertInstanceOf(TimeoutException.class, failure.getCause());
      } finally {
        release.countDown();
      }
    }

    @Test
    void toEitherCollectsTimeoutAndSuccess() {
      final var release = new CountDownLatch(1);
      try {
        final var results =
            assertTimeoutPreemptively(
                Duration.ofSeconds(3),
                () ->
                    parallel
                        .withTimeout(Duration.ofMillis(100))
                        .toEither(
                            List.of(1, 2),
                            i ->
                                i == 1
                                    ? waitIgnoringInterrupts(release, new CountDownLatch(1))
                                    : "ok"));
        assertInstanceOf(TimeoutException.class, results.get(0).failure());
        assertEquals("ok", results.get(1).result());
      } finally {
        release.countDown();
      }
    }

    @Test
    void asyncPreservesContextAndRunsOnVirtualThread() {
      MDC.put("traceId", "timed-parent");
      final var supplier =
          parallel
              .withTimeout(Duration.ofSeconds(5))
              .async(
                  () -> {
                    assertTrue(Thread.currentThread().isVirtual());
                    final var traceId = MDC.get("traceId");
                    MDC.put("traceId", "timed-child");
                    return traceId;
                  });

      assertEquals("timed-parent", supplier.get());
      assertEquals("timed-parent", MDC.get("traceId"));
    }

    @Test
    void preservesTaskFailureBeforeTimeout() {
      final var original = new IllegalArgumentException("failed");
      final var supplier =
          parallel
              .withTimeout(Duration.ofSeconds(5))
              .async(
                  () -> {
                    throw original;
                  });
      assertSame(original, assertThrows(IllegalArgumentException.class, supplier::get));
    }

    @Test
    void completesWithinTimeout() {
      final var timedParallel =
          Parallel.create(new Slf4jMdcContextPropagator()).withTimeout(Duration.ofSeconds(5));
      final var results = timedParallel.map(List.of(1, 2, 3), i -> i * 10);
      assertEquals(List.of(10, 20, 30), results);
    }

    @Test
    void interruptsSlowTask() {
      final var timedParallel =
          Parallel.create(new Slf4jMdcContextPropagator()).withTimeout(Duration.ofMillis(50));
      assertThrows(
          RuntimeException.class,
          () ->
              timedParallel.map(
                  List.of(1),
                  i -> {
                    try {
                      Thread.sleep(5000);
                    } catch (final InterruptedException e) {
                      Thread.currentThread().interrupt();
                      throw new RuntimeException(e);
                    }
                    return i;
                  }));
    }

    @Test
    void fastTasksUnaffected() {
      final var timedParallel =
          Parallel.create(new Slf4jMdcContextPropagator()).withTimeout(Duration.ofSeconds(1));
      final var result = timedParallel.map(List.of("a", "b"), s -> s.toUpperCase());
      assertEquals(List.of("A", "B"), result);
    }

    @Test
    void combinesWithMaxConcurrency() {
      final var timedParallel =
          Parallel.create(new Slf4jMdcContextPropagator())
              .withMaxConcurrency(2)
              .withTimeout(Duration.ofSeconds(5));
      final var results = timedParallel.map(List.of(1, 2, 3, 4), i -> i * 10);
      assertEquals(List.of(10, 20, 30, 40), results);
    }

    @Test
    void batchCanOutlastPerTaskTimeout() {
      final var timedParallel = parallel.withMaxConcurrency(1).withTimeout(Duration.ofMillis(100));
      final var items = IntStream.range(0, 10).boxed().toList();
      final var started = System.nanoTime();

      final var results =
          assertTimeoutPreemptively(
              Duration.ofSeconds(1),
              () ->
                  timedParallel.map(
                      items,
                      item -> {
                        try {
                          Thread.sleep(Duration.ofMillis(50));
                        } catch (InterruptedException e) {
                          Thread.currentThread().interrupt();
                          throw new RuntimeException(e);
                        }
                        return item;
                      }));

      assertEquals(items, results, "all ten tasks must finish within their individual timeout");
      assertTrue(
          System.nanoTime() - started >= Duration.ofMillis(500).toNanos(),
          "the sequential batch must be allowed to take 500 ms despite a 100 ms timeout");
    }

    @Test
    void mapFailsWithinOneSecondWhenTaskExceedsTimeout() throws InterruptedException {
      final var timedParallel = parallel.withMaxConcurrency(1).withTimeout(Duration.ofMillis(100));
      final var items = IntStream.range(0, 10).boxed().toList();
      final var interrupted = new CountDownLatch(1);

      final var failure =
          assertTimeoutPreemptively(
              Duration.ofSeconds(1),
              () ->
                  assertThrows(
                      RuntimeException.class,
                      () ->
                          timedParallel.map(
                              items,
                              item -> {
                                try {
                                  Thread.sleep(Duration.ofMillis(200));
                                } catch (InterruptedException e) {
                                  interrupted.countDown();
                                  Thread.currentThread().interrupt();
                                  throw new RuntimeException(e);
                                }
                                return item;
                              })));

      assertInstanceOf(TimeoutException.class, failure.getCause());
      assertTrue(interrupted.await(1, TimeUnit.SECONDS), "the timed-out task must be interrupted");
    }

    @Test
    void toEitherCollectsFiveTimeoutsWithinOneSecond() {
      final var timedParallel = parallel.withMaxConcurrency(1).withTimeout(Duration.ofMillis(100));
      final var items = IntStream.range(0, 5).boxed().toList();
      final var started = System.nanoTime();

      final var results =
          assertTimeoutPreemptively(
              Duration.ofSeconds(1),
              () ->
                  timedParallel.toEither(
                      items,
                      item -> {
                        try {
                          Thread.sleep(Duration.ofMillis(200));
                        } catch (InterruptedException e) {
                          Thread.currentThread().interrupt();
                          throw new RuntimeException(e);
                        }
                        return item;
                      }));

      assertEquals(5, results.size());
      results.forEach(result -> assertInstanceOf(TimeoutException.class, result.failure()));
      assertTrue(
          System.nanoTime() - started >= Duration.ofMillis(500).toNanos(),
          "five sequential task timeouts must take at least 500 ms");
    }

    @Test
    void rejectsZeroTimeout() {
      assertThrows(
          IllegalArgumentException.class,
          () -> Parallel.create(new Slf4jMdcContextPropagator()).withTimeout(Duration.ZERO));
    }

    @Test
    void rejectsNegativeTimeout() {
      assertThrows(
          IllegalArgumentException.class,
          () ->
              Parallel.create(new Slf4jMdcContextPropagator()).withTimeout(Duration.ofMillis(-1)));
    }
  }

  @Nested
  class SharedLimit {

    private final AtomicInteger current = new AtomicInteger();
    private final AtomicInteger peak = new AtomicInteger();

    /** Simulates a 50 ms call to an external service and records peak concurrency. */
    private int callExternalService(int item) {
      final var now = current.incrementAndGet();
      peak.accumulateAndGet(now, Math::max);
      try {
        Thread.sleep(50);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      } finally {
        current.decrementAndGet();
      }
      return item;
    }

    /** Starts every request at the same moment, like simultaneous incoming requests. */
    private void runSimultaneously(Runnable... requests) throws Exception {
      final var start = new CountDownLatch(1);
      final var running = new ArrayList<FutureTask<Void>>();
      for (final var request : requests) {
        final var task =
            new FutureTask<Void>(
                () -> {
                  start.await();
                  request.run();
                  return null;
                });
        running.add(task);
        Thread.startVirtualThread(task);
      }
      start.countDown();
      for (final var task : running) {
        task.get(10, TimeUnit.SECONDS);
      }
    }

    @Test
    void limitsSimultaneousCallsOnOneInstance() throws Exception {
      final var limit = new Semaphore(3);
      final var limited = parallel.withSharedLimit(limit);
      final var items = IntStream.range(0, 12).boxed().toList();

      runSimultaneously(
          () -> assertEquals(items, limited.map(items, this::callExternalService)),
          () -> assertEquals(items, limited.map(items, this::callExternalService)));

      assertTrue(peak.get() <= 3, "expected max 3 across both calls, but was " + peak.get());
      // A worker releases its permit before it publishes its result, so all are back by now.
      assertEquals(3, limit.availablePermits());
    }

    @Test
    void limitsInstancesSharingTheSameSemaphore() throws Exception {
      final var limit = new Semaphore(2);
      final var first = parallel.withSharedLimit(limit);
      final var second =
          Parallel.create()
              .withSharedLimit(limit)
              .withMaxConcurrency(5)
              .withTimeout(Duration.ofSeconds(5));
      final var items = IntStream.range(0, 8).boxed().toList();

      runSimultaneously(
          () -> first.map(items, this::callExternalService),
          () -> second.toEither(items, this::callExternalService));

      assertTrue(peak.get() <= 2, "expected max 2 across both instances, but was " + peak.get());
      // A worker releases its permit before it publishes its result, so all are back by now.
      assertEquals(2, limit.availablePermits());
    }

    @Test
    void appliesToAsync() throws Exception {
      final var limit = new Semaphore(2);
      final var limited = parallel.withSharedLimit(limit);

      final var suppliers =
          IntStream.range(0, 8).mapToObj(i -> limited.async(() -> callExternalService(i))).toList();
      assertEquals(
          IntStream.range(0, 8).boxed().toList(), suppliers.stream().map(Supplier::get).toList());

      assertTrue(peak.get() <= 2, "expected max 2 async tasks, but was " + peak.get());
      // A worker releases its permit before it publishes its result, so all are back by now.
      assertEquals(2, limit.availablePermits());
    }

    @Test
    void propagatesMdc() {
      MDC.put("traceId", "shared-limit-trace");
      final var limited = parallel.withSharedLimit(new Semaphore(1));
      final var results = limited.map(List.of(1, 2, 3), i -> MDC.get("traceId"));
      assertTrue(results.stream().allMatch("shared-limit-trace"::equals));
    }

    @Test
    void returnsPermitsAfterFailure() throws Exception {
      final var limit = new Semaphore(2);
      final var limited = parallel.withSharedLimit(limit);

      assertThrows(
          IllegalStateException.class,
          () ->
              limited.map(
                  List.of(1, 2, 3, 4, 5),
                  i -> {
                    if (i == 3) {
                      throw new IllegalStateException("failed");
                    }
                    return callExternalService(i);
                  }));

      // map() does not wait for cancelled workers to exit, so wait for their permits.
      await()
          .atMost(Duration.ofSeconds(3))
          .untilAsserted(() -> assertEquals(2, limit.availablePermits()));
    }

    @Test
    void cancelledTaskWaitingForPermitNeverRuns() throws Exception {
      final var limit = new Semaphore(1);
      limit.acquire(); // occupy the only permit
      final var started = new AtomicInteger();
      final var waiting =
          new FutureTask<>(
              () ->
                  parallel
                      .withSharedLimit(limit)
                      .map(
                          List.of(0, 1, 2),
                          i -> {
                            started.incrementAndGet();
                            return i;
                          }));
      final var caller = Thread.startVirtualThread(waiting);

      // Interrupting the map() caller cancels its tasks, which are all waiting for the permit.
      // An interrupted async() waiter does not cancel its task, so map() is the way to cancel.
      await()
          .atMost(Duration.ofSeconds(3))
          .untilAsserted(() -> assertEquals(3, limit.getQueueLength()));
      caller.interrupt();
      final var failure =
          assertThrows(ExecutionException.class, () -> waiting.get(3, TimeUnit.SECONDS));
      assertInstanceOf(InterruptedException.class, failure.getCause().getCause());

      // The cancelled workers must stop waiting, not hold their place until a permit frees up.
      await()
          .atMost(Duration.ofSeconds(3))
          .untilAsserted(() -> assertFalse(limit.hasQueuedThreads()));
      limit.release();
      // Negative check, so it needs a short wait: gives a worker that wrongly ran, or wrongly
      // released a permit it never acquired, time to show up in the assertions below.
      Thread.sleep(100);
      assertEquals(0, started.get(), "tasks cancelled while waiting for a permit must not run");
      assertEquals(1, limit.availablePermits());
    }

    @Test
    void timeWaitingForPermitDoesNotCountTowardTimeout() {
      final var limited =
          parallel.withSharedLimit(new Semaphore(1)).withTimeout(Duration.ofMillis(150));
      final var items = IntStream.range(0, 5).boxed().toList();

      // Each task runs for 50 ms, but the last one waits about 200 ms for the only permit.
      assertEquals(items, limited.map(items, this::callExternalService));
    }

    @Test
    void timedOutTaskKeepsPermitUntilItExits() throws Exception {
      final var limit = new Semaphore(1);
      final var release = new CountDownLatch(1);
      final var interrupted = new CountDownLatch(1);
      final var supplier =
          parallel
              .withSharedLimit(limit)
              .withTimeout(Duration.ofMillis(50))
              .async(() -> waitIgnoringInterrupts(release, interrupted));
      try {
        final var failure = assertThrows(RuntimeException.class, supplier::get);
        assertInstanceOf(TimeoutException.class, failure.getCause());
        assertTrue(interrupted.await(3, TimeUnit.SECONDS));
        assertEquals(
            0,
            limit.availablePermits(),
            "a timed-out task that is still running must keep its permit");
      } finally {
        release.countDown();
      }
      await()
          .atMost(Duration.ofSeconds(3))
          .untilAsserted(() -> assertEquals(1, limit.availablePermits()));
    }

    @Test
    void rejectsNullLimit() {
      assertThrows(NullPointerException.class, () -> parallel.withSharedLimit(null));
    }
  }

  /** Blocks until {@code release} opens, counting down {@code interrupted} on each interrupt. */
  private static String waitIgnoringInterrupts(CountDownLatch release, CountDownLatch interrupted) {
    while (release.getCount() > 0) {
      try {
        release.await();
      } catch (InterruptedException ignored) {
        interrupted.countDown();
      }
    }
    return "late result";
  }
}

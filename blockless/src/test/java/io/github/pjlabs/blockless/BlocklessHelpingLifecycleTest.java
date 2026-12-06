package io.github.pjlabs.blockless;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class BlocklessHelpingLifecycleTest {
  @Test
  void shutdownClosesIntakeAndDrainsQueuedTasksWithHelping() throws Exception {
    final var enterWait = new CountDownLatch(1);
    final var stage = new CompletableFuture<String>();
    final var completed = new AtomicInteger();
    try (final var executor = BlocklessHelpingExecutor.newFixedThreadPool(1, 2)) {
      try {
        final var caller =
            executor.submit(
                () -> {
                  enterWait.await();
                  return Blockless.get(stage);
                });
        final var queued = new ArrayList<Future<Boolean>>();
        for (var i = 0; i < 128; i++) {
          queued.add(
              executor.submit(
                  () -> {
                    completed.incrementAndGet();
                    return Thread.currentThread().isVirtual();
                  }));
        }
        executor.shutdown();
        assertTrue(executor.isShutdown());
        assertThrows(RejectedExecutionException.class, () -> executor.execute(() -> {}));
        enterWait.countDown();
        for (final var task : queued) assertTrue(task.get(5, TimeUnit.SECONDS));
        assertEquals(128, completed.get());
        assertFalse(caller.isDone());
        stage.complete("done");
        assertEquals("done", caller.get(5, TimeUnit.SECONDS));
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      } finally {
        enterWait.countDown();
        stage.complete("cleanup");
      }
    }
  }

  @Test
  void gracefulShutdownWaitsForHelpedWorkAfterPlatformCallerReturns() throws Exception {
    final var stage = new CompletableFuture<String>();
    final var helpedStarted = new CountDownLatch(1);
    final var releaseCleanup = new CountDownLatch(1);
    try (final var executor = BlocklessHelpingExecutor.newFixedThreadPool(1)) {
      try {
        final var caller = executor.submit(() -> Blockless.get(stage));
        final var helped =
            executor.submit(
                () -> {
                  try {
                    helpedStarted.countDown();
                    return "helped";
                  } finally {
                    awaitUninterruptibly(releaseCleanup);
                  }
                });
        assertTrue(helpedStarted.await(5, TimeUnit.SECONDS));
        executor.shutdown();
        stage.complete("caller done");
        assertEquals("caller done", caller.get(5, TimeUnit.SECONDS));
        assertFalse(executor.awaitTermination(50, TimeUnit.MILLISECONDS));
        assertFalse(executor.isTerminated());
        releaseCleanup.countDown();
        assertEquals("helped", helped.get(5, TimeUnit.SECONDS));
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
      } finally {
        stage.complete("cleanup");
        releaseCleanup.countDown();
      }
    }
  }

  @Test
  void shutdownCompletesWithoutAnAwaitTerminationCall() throws Exception {
    final var stage = new CompletableFuture<String>();
    final var helpedStarted = new CountDownLatch(1);
    final var releaseHelped = new CountDownLatch(1);
    final var executor = BlocklessHelpingExecutor.newFixedThreadPool(1);
    try {
      final var caller = executor.submit(() -> Blockless.get(stage));
      final var helped =
          executor.submit(
              () -> {
                helpedStarted.countDown();
                releaseHelped.await();
                return "helped";
              });
      assertTrue(helpedStarted.await(5, TimeUnit.SECONDS));
      executor.shutdown();
      stage.complete("caller done");
      assertEquals("caller done", caller.get(5, TimeUnit.SECONDS));
      assertFalse(executor.isTerminated());
      releaseHelped.countDown();
      assertEquals("helped", helped.get(5, TimeUnit.SECONDS));
      final var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (!executor.isTerminated() && System.nanoTime() < deadline) {
        Thread.sleep(1);
      }
      assertTrue(executor.isTerminated());
    } finally {
      stage.complete("cleanup");
      releaseHelped.countDown();
      executor.shutdownNow();
      assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  void shutdownNowReturnsQueuedWorkAndInterruptsRunningWork() throws Exception {
    final var started = new CountDownLatch(1);
    final var hold = new CountDownLatch(1);
    final var interrupted = new AtomicBoolean();
    final var queuedExecutions = new AtomicInteger();
    try (final var executor = BlocklessHelpingExecutor.newFixedThreadPool(1)) {
      try {
        final var running =
            executor.submit(
                () -> {
                  started.countDown();
                  try {
                    hold.await();
                  } catch (InterruptedException failure) {
                    interrupted.set(true);
                  }
                });
        assertTrue(started.await(5, TimeUnit.SECONDS));
        final Runnable queued = queuedExecutions::incrementAndGet;
        final var future = new FutureTask<Void>(() -> null);
        executor.execute(queued);
        executor.execute(future);
        final var abandoned = executor.shutdownNow();
        assertTrue(abandoned.contains(queued));
        assertTrue(abandoned.contains(future));
        running.get(5, TimeUnit.SECONDS);
        assertTrue(interrupted.get());
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        assertEquals(0, queuedExecutions.get());
        // As with ThreadPoolExecutor, the caller owns the returned, unstarted Futures.
        assertFalse(future.isDone());
        assertTrue(future.cancel(false));
      } finally {
        hold.countDown();
      }
    }
  }

  @Test
  void gracefulShutdownDoesNotNeedAnotherThreadFromTheFactory() throws Exception {
    final var attempts = new AtomicInteger();
    final var started = new CountDownLatch(1);
    final var releaseWorker = new CountDownLatch(1);
    final ThreadFactory factory =
        task -> {
          if (attempts.incrementAndGet() == 2)
            throw new IllegalStateException("second worker unavailable");
          return Thread.ofPlatform().unstarted(task);
        };
    try (final var executor = BlocklessHelpingExecutor.newFixedThreadPool(2, factory)) {
      try {
        final var task =
            executor.submit(
                () -> {
                  started.countDown();
                  releaseWorker.await();
                  return "done";
                });
        assertTrue(started.await(5, TimeUnit.SECONDS));
        executor.shutdown();
        releaseWorker.countDown();
        assertEquals("done", task.get(5, TimeUnit.SECONDS));
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        assertEquals(1, attempts.get());
      } finally {
        releaseWorker.countDown();
      }
    }
  }

  private static void awaitUninterruptibly(CountDownLatch latch) {
    var interrupted = false;
    while (true) {
      try {
        latch.await();
        break;
      } catch (InterruptedException ignored) {
        interrupted = true;
      }
    }
    if (interrupted) Thread.currentThread().interrupt();
  }
}

package io.github.pjlabs.blockless;

import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A platform-thread executor whose workers start queued tasks on virtual threads while waiting
 * through Blockless. The waiting caller keeps its thread and stack.
 *
 * <p>The worker count limits platform workers; {@code maxHelped} separately limits helped tasks.
 * Use {@link PropagatingExecutorService} for explicit context propagation. Helped threads inherit
 * inheritable thread locals and the context class loader at submission time.
 *
 * <p>{@link #shutdown()} closes intake and lets accepted work drain, with helping still active. Use
 * {@link #awaitTermination} or {@link #close()} to wait for task bodies and their cleanup,
 * including helped tasks. Independently started supplier bodies retain their separate lifetime.
 * {@link #shutdownNow()} requests interruption and returns unstarted tasks using the platform
 * executor's queue semantics. This API is experimental and may change.
 */
public final class BlocklessHelpingExecutor extends AbstractExecutorService {
  private final LinkedBlockingDeque<Runnable> queue = new LinkedBlockingDeque<>();
  private final ThreadPoolExecutor platform;
  private final Semaphore helpedSlots;
  private final Set<Thread> helped = ConcurrentHashMap.newKeySet();
  private final Set<Semaphore> waiters = ConcurrentHashMap.newKeySet();
  private final AtomicLong sequence = new AtomicLong();
  // Intake holds one registration until shutdown closes it.
  private final AtomicLong outstanding = new AtomicLong(1);
  private final AtomicBoolean intakeClosed = new AtomicBoolean();
  private final CountDownLatch drained = new CountDownLatch(1);
  private volatile boolean stopping;

  /** Creates fixed non-daemon platform workers with unbounded helping. */
  public static ExecutorService newFixedThreadPool(int workers) {
    return newFixedThreadPool(workers, Executors.defaultThreadFactory());
  }

  /** Creates fixed platform workers from {@code factory} with unbounded helping. */
  public static ExecutorService newFixedThreadPool(int workers, ThreadFactory factory) {
    return new BlocklessHelpingExecutor(workers, 0, factory);
  }

  /** Creates fixed non-daemon platform workers and at most {@code maxHelped} helped tasks. */
  public static ExecutorService newFixedThreadPool(int workers, int maxHelped) {
    return newFixedThreadPool(workers, maxHelped, Executors.defaultThreadFactory());
  }

  /** Creates fixed platform workers from {@code factory}, with a separate cap on helped tasks. */
  public static ExecutorService newFixedThreadPool(
      int workers, int maxHelped, ThreadFactory factory) {
    if (maxHelped < 1) throw new IllegalArgumentException("maxHelped must be positive");
    return new BlocklessHelpingExecutor(workers, maxHelped, factory);
  }

  BlocklessHelpingExecutor(int workers, int maxHelped, ThreadFactory factory) {
    Objects.requireNonNull(factory, "factory");
    helpedSlots = maxHelped == 0 ? null : new Semaphore(maxHelped);
    platform =
        new ThreadPoolExecutor(
            workers,
            workers,
            0,
            TimeUnit.SECONDS,
            queue,
            task -> {
              final var thread = Objects.requireNonNull(factory.newThread(task));
              if (thread.isVirtual())
                throw new IllegalArgumentException("Platform factory required");
              return thread;
            });
    HelpingWait.enabled = true;
  }

  @Override
  public void execute(Runnable task) {
    Objects.requireNonNull(task, "task");
    if (platform.isShutdown()) throw new RejectedExecutionException("Executor shut down");
    final var dispatch = new Dispatch(task);
    registerTask();
    try {
      platform.execute(dispatch);
    } catch (RuntimeException | Error failure) {
      queue.remove(dispatch);
      taskFinished();
      throw failure;
    }
    signalProgress();
  }

  void signalProgress() {
    waiters.forEach(Semaphore::release);
  }

  void helpUntil(CountDownLatch latch) throws InterruptedException {
    final var wake = new Semaphore(0);
    waiters.add(wake);
    try {
      while (true) {
        wake.drainPermits();
        if (latch.getCount() == 0) return;
        if (Thread.interrupted() || stopping) throw new InterruptedException();
        if (!helpOne()) wake.acquire();
      }
    } finally {
      waiters.remove(wake);
    }
  }

  private boolean helpOne() {
    if (helpedSlots != null && !helpedSlots.tryAcquire()) return false;
    final var dispatch = (Dispatch) queue.poll();
    if (dispatch == null) {
      releaseSlot();
      return false;
    }
    helped.add(dispatch.virtual);
    try {
      dispatch.virtual.start();
    } catch (RuntimeException | Error failure) {
      helped.remove(dispatch.virtual);
      releaseSlot();
      queue.addFirst(dispatch);
      signalProgress();
      throw failure;
    }
    if (stopping) dispatch.virtual.interrupt();
    return true;
  }

  private void releaseSlot() {
    if (helpedSlots != null) helpedSlots.release();
  }

  @Override
  public void shutdown() {
    platform.shutdown();
    closeIntake();
  }

  @Override
  public List<Runnable> shutdownNow() {
    stopping = true;
    final var abandoned = platform.shutdownNow();
    closeIntake();
    helped.forEach(Thread::interrupt);
    for (final var task : abandoned) taskFinished();
    return abandoned.stream().map(task -> ((Dispatch) task).task).toList();
  }

  @Override
  public boolean isShutdown() {
    return platform.isShutdown();
  }

  @Override
  public boolean isTerminated() {
    return platform.isTerminated() && drained.getCount() == 0;
  }

  @Override
  public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
    final var nanos = unit.toNanos(timeout);
    final var start = System.nanoTime();
    if (!platform.awaitTermination(nanos, TimeUnit.NANOSECONDS)) return false;
    return drained.await(Math.max(0, nanos - (System.nanoTime() - start)), TimeUnit.NANOSECONDS);
  }

  private void registerTask() {
    long count;
    do {
      count = outstanding.get();
      if (count == 0) throw new RejectedExecutionException("Executor shut down");
    } while (!outstanding.compareAndSet(count, count + 1));
  }

  private void taskFinished() {
    if (outstanding.decrementAndGet() == 0) drained.countDown();
  }

  private void closeIntake() {
    if (intakeClosed.compareAndSet(false, true)) taskFinished();
    signalProgress();
  }

  private final class Dispatch implements Runnable {
    private final Runnable task;
    private final Thread virtual;

    private Dispatch(Runnable task) {
      this.task = task;
      virtual =
          Thread.ofVirtual()
              .name("blockless-help-" + sequence.incrementAndGet())
              .unstarted(this::runHelped);
    }

    @Override
    public void run() {
      HelpingWait.CURRENT.set(BlocklessHelpingExecutor.this);
      try {
        task.run();
      } finally {
        HelpingWait.CURRENT.remove();
        taskFinished();
      }
    }

    private void runHelped() {
      try {
        task.run();
      } finally {
        helped.remove(Thread.currentThread());
        releaseSlot();
        taskFinished();
        signalProgress();
      }
    }
  }
}

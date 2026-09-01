package com.sparklearn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * TaskScheduler 与 TaskSetManager 的测试。
 *
 * <p>第 9 章的 TaskScheduler 只负责把 Task 提交到线程池；Task 级失败由
 * TaskSetManager 在这一层重试：普通异常重试到上限就上报 taskSetFailed，
 * FetchFailedException 不重试，直接上报 taskFailed。
 */
final class TaskSchedulerTest {

    @Test
    void listRddSplitsDataAcrossPartitions() {
        try (SparkContext sc = new SparkContext(3)) {
            RDD<Integer> rdd = sc.parallelize(Arrays.asList(1, 2, 3, 4, 5), 3);

            assertEquals(List.of(new Partition(0), new Partition(1), new Partition(2)), rdd.partitions());
            assertEquals(List.of(1, 2), collectPartition(rdd, new Partition(0)));
            assertEquals(List.of(3, 4), collectPartition(rdd, new Partition(1)));
            assertEquals(List.of(5), collectPartition(rdd, new Partition(2)));
        }
    }

    @Test
    void submitTasksRunsTasksConcurrently() throws InterruptedException {
        CountDownLatch allPartitionsStarted = new CountDownLatch(4);
        Set<String> workerThreads = ConcurrentHashMap.newKeySet();

        try (TaskScheduler scheduler = new TaskScheduler(4, 4, false)) {
            RecordingHandler handler = new RecordingHandler(4);
            scheduler.submitTasks(List.of(
                    () -> runConcurrentTask(1, allPartitionsStarted, workerThreads),
                    () -> runConcurrentTask(2, allPartitionsStarted, workerThreads),
                    () -> runConcurrentTask(3, allPartitionsStarted, workerThreads),
                    () -> runConcurrentTask(4, allPartitionsStarted, workerThreads)),
                    new int[] {0, 1, 2, 3}, 0, 0, handler);

            assertTrue(handler.await(5, TimeUnit.SECONDS));
            assertEquals(List.of(1, 2, 3, 4), handler.results);
            assertEquals(4, workerThreads.size());
        }
    }

    @Test
    void taskSetManagerRetriesOrdinaryFailures() throws InterruptedException {
        AtomicInteger attempts = new AtomicInteger();

        try (TaskScheduler scheduler = new TaskScheduler(1, 2, false)) {
            RecordingHandler handler = new RecordingHandler(1);
            scheduler.submitTasks(List.of(() -> {
                if (attempts.incrementAndGet() == 1) {
                    throw new IllegalArgumentException("transient failure");
                }
                return "ok";
            }), new int[] {0}, 0, 0, handler);

            assertTrue(handler.await(5, TimeUnit.SECONDS));
            assertEquals(1, handler.successCount.get());
            assertEquals(0, handler.failureCount.get());
            assertEquals(0, handler.taskSetFailureCount.get());
        }

        // 第一次失败 + 一次重试
        assertEquals(2, attempts.get());
    }

    @Test
    void taskSetManagerAbortsAfterRetryLimit() throws InterruptedException {
        AtomicInteger attempts = new AtomicInteger();

        try (TaskScheduler scheduler = new TaskScheduler(1, 2, false)) {
            RecordingHandler handler = new RecordingHandler(1);
            scheduler.submitTasks(List.of(() -> {
                attempts.incrementAndGet();
                throw new IllegalArgumentException("permanent failure");
            }), new int[] {0}, 0, 0, handler);

            assertTrue(handler.await(5, TimeUnit.SECONDS));
            assertEquals(0, handler.successCount.get());
            assertEquals(0, handler.failureCount.get());
            assertEquals(1, handler.taskSetFailureCount.get());
            assertTrue(handler.taskSetFailures.get(0).contains("failed 2 times"));
        }

        // 最多尝试 2 次
        assertEquals(2, attempts.get());
    }

    @Test
    void fetchFailureIsReportedWithoutRetry() throws InterruptedException {
        AtomicInteger attempts = new AtomicInteger();

        try (SparkContext sc = new SparkContext(1);
                TaskScheduler scheduler = new TaskScheduler(1, 4, false)) {
            RDD<KeyValuePair<String, Integer>> stub = sc.parallelize(List.of(), 1);
            ShuffleDependency<String, Integer> dependency =
                    new ShuffleDependency<>(0, stub, 1, new File("."), Integer::sum);
            RecordingHandler handler = new RecordingHandler(1);
            scheduler.submitTasks(List.of(() -> {
                attempts.incrementAndGet();
                throw new FetchFailedException(dependency, 1, 0, new File("missing"), null);
            }), new int[] {0}, 0, 0, handler);

            assertTrue(handler.await(5, TimeUnit.SECONDS));
            assertEquals(0, handler.successCount.get());
            assertEquals(1, handler.failureCount.get());
            assertEquals(0, handler.taskSetFailureCount.get());
            assertTrue(handler.errors.get(0) instanceof FetchFailedException);
        }

        // Fetch 失败不在 TaskSetManager 重试，只执行一次
        assertEquals(1, attempts.get());
    }

    @Test
    void invalidThreadCountFailsClearly() {
        assertThrows(IllegalArgumentException.class, () -> new TaskScheduler(0, 4, false));
        assertThrows(IllegalArgumentException.class, () -> new TaskScheduler(1, 0, false));
    }

    private static <T> List<T> collectPartition(RDD<T> rdd, Partition partition) {
        java.util.List<T> result = new java.util.ArrayList<>();
        rdd.iterator(partition).forEachRemaining(result::add);
        return result;
    }

    private static int runConcurrentTask(
            int number,
            CountDownLatch allPartitionsStarted,
            Set<String> workerThreads) {
        workerThreads.add(Thread.currentThread().getName());
        allPartitionsStarted.countDown();
        try {
            allPartitionsStarted.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return number;
    }

    /** 收集 TaskScheduler 回调结果的测试辅助类。 */
    private static final class RecordingHandler implements TaskCompletionHandler {

        final List<Object> results = new java.util.ArrayList<>(java.util.Collections.nCopies(4, null));
        final AtomicInteger successCount = new AtomicInteger();
        final AtomicInteger failureCount = new AtomicInteger();
        final List<Throwable> errors = new java.util.ArrayList<>();
        final List<String> taskSetFailures = new java.util.ArrayList<>();
        final AtomicInteger taskSetFailureCount = new AtomicInteger();
        private final CountDownLatch done;

        RecordingHandler(int expected) {
            this.done = new CountDownLatch(expected);
        }

        @Override
        public synchronized void taskSucceeded(int stageId, int stageAttemptId, int partitionIndex, Object result) {
            results.set(partitionIndex, result);
            successCount.incrementAndGet();
            done.countDown();
        }

        @Override
        public synchronized void taskFailed(int stageId, int stageAttemptId, int partitionIndex, Throwable error) {
            errors.add(error);
            failureCount.incrementAndGet();
            done.countDown();
        }

        @Override
        public synchronized void taskSetFailed(int stageId, int stageAttemptId, String reason) {
            taskSetFailures.add(reason);
            taskSetFailureCount.incrementAndGet();
            done.countDown();
        }

        boolean await(long timeout, TimeUnit unit) throws InterruptedException {
            return done.await(timeout, unit);
        }
    }
}

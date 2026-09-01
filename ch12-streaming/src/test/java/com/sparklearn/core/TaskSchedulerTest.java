package com.sparklearn.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.sparklearn.core.rdd.RDD;
import com.sparklearn.core.rdd.ShuffledRDD;
import com.sparklearn.core.scheduler.LocalSchedulerBackend;
import com.sparklearn.core.scheduler.Task;
import com.sparklearn.core.scheduler.TaskCompletionHandler;
import com.sparklearn.core.scheduler.TaskContext;
import com.sparklearn.core.scheduler.TaskScheduler;
import com.sparklearn.core.shuffle.FetchFailedException;
import com.sparklearn.core.util.SerializableFunction;
import org.junit.jupiter.api.Test;

/**
 * TaskScheduler（含 TaskSetManager）的本地模式测试。
 *
 * <p>TaskScheduler 决定"跑什么"：每个提交组成一个 TaskSetManager，
 * 普通失败在它那里计数重试，重试耗尽才上报 taskSetFailed；
 * Fetch 失败不重试，直接上报 taskFailed。"送到哪"由
 * LocalSchedulerBackend 把 Task 交给线程池。
 */
final class TaskSchedulerTest {

    @Test
    void listRddSplitsDataAcrossPartitions() {
        try (SparkContext sc = new SparkContext(3)) {
            RDD<Integer> rdd = sc.parallelize(List.of(1, 2, 3, 4, 5), 3);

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

        try (TaskScheduler scheduler = new TaskScheduler(new LocalSchedulerBackend(4), 4, false)) {
            RecordingHandler handler = new RecordingHandler(4);
            scheduler.submitTasks(List.of(
                    task(context -> runConcurrentTask(1, allPartitionsStarted, workerThreads)),
                    task(context -> runConcurrentTask(2, allPartitionsStarted, workerThreads)),
                    task(context -> runConcurrentTask(3, allPartitionsStarted, workerThreads)),
                    task(context -> runConcurrentTask(4, allPartitionsStarted, workerThreads))),
                    new int[] {0, 1, 2, 3}, 0, 0, handler);

            assertTrue(handler.await(5, TimeUnit.SECONDS));
            assertEquals(List.of(1, 2, 3, 4), handler.results);
            assertEquals(4, workerThreads.size());
        }
    }

    @Test
    void taskSetManagerRetriesOrdinaryFailures() throws InterruptedException {
        AtomicInteger attempts = new AtomicInteger();

        try (TaskScheduler scheduler = new TaskScheduler(new LocalSchedulerBackend(1), 2, false)) {
            RecordingHandler handler = new RecordingHandler(1);
            scheduler.submitTasks(List.of(task(context -> {
                if (attempts.incrementAndGet() == 1) {
                    throw new IllegalArgumentException("transient failure");
                }
                return 1;
            })), new int[] {0}, 0, 0, handler);

            assertTrue(handler.await(5, TimeUnit.SECONDS));
            assertEquals(1, handler.successCount.get());
            assertEquals(0, handler.failureCount.get());
            assertEquals(0, handler.taskSetFailureCount.get());
        }

        // 第一次执行 + 一次重试
        assertEquals(2, attempts.get());
    }

    @Test
    void taskSetManagerAbortsAfterRetryLimit() throws InterruptedException {
        AtomicInteger attempts = new AtomicInteger();

        try (TaskScheduler scheduler = new TaskScheduler(new LocalSchedulerBackend(1), 2, false)) {
            RecordingHandler handler = new RecordingHandler(1);
            scheduler.submitTasks(List.of(task(context -> {
                attempts.incrementAndGet();
                throw new IllegalArgumentException("permanent failure");
            })), new int[] {0}, 0, 0, handler);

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
                TaskScheduler scheduler = new TaskScheduler(new LocalSchedulerBackend(1), 4, false)) {
            ShuffleDependency<String, Integer> dependency =
                    shuffleDependency(sc);
            RecordingHandler handler = new RecordingHandler(1);
            scheduler.submitTasks(List.of(task(context -> {
                attempts.incrementAndGet();
                throw new FetchFailedException(
                        dependency, 1, 0, new File("missing"), null);
            })), new int[] {0}, 0, 0, handler);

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
    void invalidArgumentsFailClearly() {
        assertThrows(IllegalArgumentException.class,
                () -> new LocalSchedulerBackend(0));
        assertThrows(IllegalArgumentException.class,
                () -> new TaskScheduler(new LocalSchedulerBackend(1), 0, false));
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

    @SuppressWarnings("unchecked")
    private static ShuffleDependency<String, Integer> shuffleDependency(SparkContext sc) {
        ShuffledRDD<String, Integer> shuffled = sc.parallelize(
                        List.of(new KeyValuePair<>("hello", 1)),
                        1)
                .reduceByKey((left, right) -> left + right, 1);
        return (ShuffleDependency<String, Integer>)
                shuffled.dependencies().get(0);
    }

    private static Task<Integer> task(
            SerializableFunction<TaskContext, Integer> function) {
        return new Task<>(0, 0) {
            @Override
            protected Integer runTask(TaskContext context) {
                return function.apply(context);
            }
        };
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

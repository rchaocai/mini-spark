package com.sparklearn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/**
 * NetworkSchedulerBackend 的异步回调测试。
 *
 * <p>Backend 只负责把 Task 送给 Executor、把成功或失败如实回调上来；
 * 失败重试由 TaskSetManager 决定。Backend 的轮换规则是
 * 「分区起点 + 任务尝试号」：重试时 TaskSetManager 传入递增的尝试号，
 * Task 自然落到下一个 Executor 上。
 */
final class NetworkSchedulerBackendTest {

    @Test
    void resultTaskCanRunInExecutorJvm() throws Exception {
        int port = availablePort();
        ExecutorHandle executor = startExecutor(port);

        try (SparkContext sc = new SparkContext(
                new NetworkSchedulerBackend(List.of("localhost:" + port)),
                3,
                false)) {
            RDD<String> rdd = sc.parallelize(
                    List.of("hello", "spark", "java"),
                    2);

            assertEquals(
                    List.of("HELLO", "SPARK"),
                    rdd.map(String::toUpperCase)
                            .filter(value -> value.startsWith("S")
                                    || value.startsWith("H"))
                            .collect());
        } finally {
            executor.close();
        }
    }

    @Test
    void fetchFailureIsReportedViaCallback() throws Exception {
        int port = availablePort();
        ExecutorHandle executor = startExecutor(port);

        try (SparkContext sc = new SparkContext(1);
             NetworkSchedulerBackend backend = new NetworkSchedulerBackend(
                     List.of("localhost:" + port))) {
            ShuffleDependency<String, Integer> dependency =
                    shuffleDependency(sc);

            RecordingHandler handler = new RecordingHandler(1);
            backend.submitTasks(List.of(
                    new FetchFailedTask(dependency)),
                    new int[] {0}, 0, 0, handler);

            assertTrue(handler.awaitFailure(5, TimeUnit.SECONDS));
            assertEquals(0, handler.successCount.get());
            assertEquals(1, handler.failureCount.get());
            assertTrue(handler.errors.get(0) instanceof FetchFailedException);
            FetchFailedException failure = (FetchFailedException) handler.errors.get(0);
            assertEquals(0, failure.mapId());
            assertEquals(0, failure.reduceId());
        } finally {
            executor.close();
        }
    }

    @Test
    void preferredLocationIsUsedBeforeRoundRobinExecutor() throws Exception {
        int unreachablePort = availablePort();
        int preferredPort = availablePort();
        ExecutorHandle executor = startExecutor(preferredPort);

        try (NetworkSchedulerBackend backend = new NetworkSchedulerBackend(
                List.of(
                        "localhost:" + unreachablePort,
                        "localhost:" + preferredPort))) {
            RecordingHandler handler = new RecordingHandler(1);
            backend.submitTasks(List.of(
                    new PreferredLocationTask("localhost:" + preferredPort)),
                    new int[] {0}, 0, 0, handler);

            assertTrue(handler.await(5, TimeUnit.SECONDS));
            assertEquals(List.of("partition-0"), handler.results);
        } finally {
            executor.close();
        }
    }

    @Test
    void largerTaskAttemptMovesTaskToTheNextExecutor() throws Exception {
        int unreachablePort = availablePort();
        int healthyPort = availablePort();
        ExecutorHandle executor = startExecutor(healthyPort);

        try (NetworkSchedulerBackend backend = new NetworkSchedulerBackend(
                List.of(
                        "localhost:" + unreachablePort,
                        "localhost:" + healthyPort))) {
            RecordingHandler handler = new RecordingHandler(1);
            // 第一次送出（任务尝试号 0）：preferred location 是不可达端口，失败
            backend.submitTask(
                    new PreferredLocationTask("localhost:" + unreachablePort),
                    0, 0, 0, 0, handler);
            handler.awaitFailure(5, TimeUnit.SECONDS);
            // TaskSetManager 重试时会传入递增的任务尝试号：轮换到健康端口
            backend.submitTask(
                    new PreferredLocationTask("localhost:" + unreachablePort),
                    0, 0, 0, 1, handler);

            assertTrue(handler.awaitSuccess(5, TimeUnit.SECONDS));
            assertEquals(List.of("partition-0"), handler.results);
        } finally {
            executor.close();
        }
    }

    @Test
    void tasksAreSentAndExecutedConcurrently() throws Exception {
        int port = availablePort();
        ExecutorHandle executor = startExecutor(port, 2);

        try (NetworkSchedulerBackend backend = new NetworkSchedulerBackend(
                List.of("localhost:" + port))) {
            ConcurrentTask.reset();
            RecordingHandler handler = new RecordingHandler(2);
            backend.submitTasks(List.of(
                    new ConcurrentTask(),
                    new ConcurrentTask()),
                    new int[] {0, 1}, 0, 0, handler);

            assertTrue(handler.await(5, TimeUnit.SECONDS));
            assertEquals(List.of(true, true), handler.results);
        } finally {
            executor.close();
        }
    }

    @Test
    void shuffleBlocksAreFetchedAcrossExecutorLocalDisks() throws Exception {
        int firstPort = availablePort();
        int secondPort = availablePort();
        ExecutorHandle first = startExecutor(firstPort, 2);
        ExecutorHandle second = startExecutor(secondPort, 2);

        try (SparkContext sc = new SparkContext(
                new NetworkSchedulerBackend(List.of(
                        "localhost:" + firstPort,
                        "localhost:" + secondPort)),
                1,
                false)) {
            ShuffledRDD<String, Integer> shuffled = sc.parallelize(
                            List.of(
                                    new KeyValuePair<>("spark", 1),
                                    new KeyValuePair<>("java", 1),
                                    new KeyValuePair<>("spark", 1),
                                    new KeyValuePair<>("rpc", 1),
                                    new KeyValuePair<>("spark", 1),
                                    new KeyValuePair<>("java", 1)),
                            4)
                    .reduceByKey(Integer::sum, 2);

            Map<String, Integer> result = shuffled.collect().stream()
                    .collect(Collectors.toMap(
                            KeyValuePair::key,
                            KeyValuePair::value));

            assertEquals(Map.of(
                    "spark", 3,
                    "java", 2,
                    "rpc", 1), result);
            assertEquals(0, countFiles(shuffled.shuffleDir()));
        } finally {
            first.close();
            second.close();
        }
    }

    private static int availablePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static ExecutorHandle startExecutor(int port) {
        return startExecutor(port, 2);
    }

    private static ExecutorHandle startExecutor(int port, int executorCores) {
        Executor executor = new Executor(
                port,
                "localhost:" + port,
                executorCores);
        Thread executorThread = new Thread(() -> {
            try {
                executor.start();
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        }, "test-executor");
        executorThread.start();
        return new ExecutorHandle(executor, executorThread);
    }

    private static int countFiles(File dir) {
        File[] files = dir.listFiles();
        return files == null ? 0 : files.length;
    }

    @SuppressWarnings("unchecked")
    private static ShuffleDependency<String, Integer> shuffleDependency(
            SparkContext sc) {
        ShuffledRDD<String, Integer> shuffled = sc.parallelize(
                        List.of(new KeyValuePair<>("hello", 1)),
                        1)
                .reduceByKey((left, right) -> left + right, 1);
        return (ShuffleDependency<String, Integer>)
                shuffled.dependencies().get(0);
    }

    private record ExecutorHandle(Executor executor, Thread thread)
            implements AutoCloseable {

        @Override
        public void close() throws Exception {
            executor.close();
            thread.join(1_000);
        }
    }

    private static final class FetchFailedTask extends Task<Void> {

        private final ShuffleDependency<String, Integer> dependency;

        private FetchFailedTask(
                ShuffleDependency<String, Integer> dependency) {
            super(0, 0);
            this.dependency = dependency;
        }

        @Override
        protected Void runTask(TaskContext context) {
            throw new FetchFailedException(
                    dependency,
                    0,
                    0,
                    new File("missing-shuffle-file"),
                    new IOException("missing"));
        }
    }

    private static final class PreferredLocationTask extends Task<String> {

        private final String location;

        private PreferredLocationTask(String location) {
            super(0, 0);
            this.location = location;
        }

        @Override
        protected String runTask(TaskContext context) {
            return "partition-" + context.partition();
        }

        @Override
        public List<String> preferredLocations() {
            return List.of(location);
        }
    }

    private static final class ConcurrentTask extends Task<Boolean> {

        private static CountDownLatch bothRunning;

        private ConcurrentTask() {
            super(0, 0);
        }

        private static void reset() {
            bothRunning = new CountDownLatch(2);
        }

        @Override
        protected Boolean runTask(TaskContext context) {
            bothRunning.countDown();
            try {
                return bothRunning.await(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }

    /** 收集 Backend 回调结果的测试辅助类。 */
    private static final class RecordingHandler implements TaskCompletionHandler {

        final List<Object> results;
        final AtomicInteger successCount = new AtomicInteger();
        final AtomicInteger failureCount = new AtomicInteger();
        final List<Throwable> errors = new java.util.ArrayList<>();
        private final CountDownLatch successLatch;
        private final CountDownLatch failureLatch;

        RecordingHandler(int expected) {
            this.results = new java.util.ArrayList<>(java.util.Collections.nCopies(expected, null));
            this.successLatch = new CountDownLatch(expected);
            this.failureLatch = new CountDownLatch(expected);
        }

        @Override
        public synchronized void taskSucceeded(int stageId, int stageAttemptId, int partitionIndex, Object result) {
            if (partitionIndex < results.size()) {
                results.set(partitionIndex, result);
            }
            successCount.incrementAndGet();
            successLatch.countDown();
        }

        @Override
        public synchronized void taskFailed(int stageId, int stageAttemptId, int partitionIndex, Throwable error) {
            errors.add(error);
            failureCount.incrementAndGet();
            failureLatch.countDown();
        }

        @Override
        public synchronized void taskSetFailed(int stageId, int stageAttemptId, String reason) {
            errors.add(new IllegalStateException(reason));
            failureCount.incrementAndGet();
            failureLatch.countDown();
        }

        boolean await(long timeout, TimeUnit unit) throws InterruptedException {
            return successLatch.await(timeout, unit);
        }

        boolean awaitSuccess(long timeout, TimeUnit unit) throws InterruptedException {
            return successLatch.await(timeout, unit);
        }

        boolean awaitFailure(long timeout, TimeUnit unit) throws InterruptedException {
            return failureLatch.await(timeout, unit);
        }
    }
}

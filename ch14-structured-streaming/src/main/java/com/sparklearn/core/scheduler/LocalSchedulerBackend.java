package com.sparklearn.core.scheduler;

import com.sparklearn.core.executor.TaskExecutionEnvironment;
import com.sparklearn.core.storage.BlockManager;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * 本地版 SchedulerBackend：Task 交给 Driver 进程里的线程池执行。
 *
 * <p>本地模式持有进程内唯一的 {@link BlockManager}：Task 执行前把它放进
 * {@link TaskExecutionEnvironment}，RDD 的 getOrCompute 就能在同进程里读写缓存。
 * Task 就是内存里的对象，不经过序列化；任务尝试号原样传给
 * {@code task.run(taskAttempt)}。
 */
public final class LocalSchedulerBackend implements SchedulerBackend {

    private final ExecutorService executor;
    private final BlockManager blockManager;

    public LocalSchedulerBackend(int numberOfThreads) {
        if (numberOfThreads <= 0) {
            throw new IllegalArgumentException("numberOfThreads must be positive");
        }
        this.executor = Executors.newFixedThreadPool(numberOfThreads);
        this.blockManager = new BlockManager(createLocalDir());
    }

    private static Path createLocalDir() {
        try {
            return Files.createTempDirectory("mini-spark-local-");
        } catch (IOException e) {
            throw new IllegalStateException("无法创建本地缓存目录", e);
        }
    }

    @Override
    public void submitTasks(
            List<? extends Task<?>> tasks,
            int[] partitionIds,
            int stageId,
            int stageAttemptId,
            TaskCompletionHandler handler) {
        Objects.requireNonNull(tasks, "tasks");
        Objects.requireNonNull(partitionIds, "partitionIds");
        Objects.requireNonNull(handler, "handler");
        for (int i = 0; i < tasks.size(); i++) {
            submitTask(
                    tasks.get(i), stageId, stageAttemptId,
                    partitionIds[i], 0, handler);
        }
    }

    @Override
    public void submitTask(
            Task<?> task,
            int stageId,
            int stageAttemptId,
            int partitionIndex,
            int taskAttempt,
            TaskCompletionHandler handler) {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(handler, "handler");
        executor.submit(() -> {
            TaskExecutionEnvironment.set("local", null, blockManager);
            try {
                Object result = task.run(taskAttempt);
                handler.taskSucceeded(stageId, stageAttemptId, partitionIndex, result);
            } catch (Throwable e) {
                handler.taskFailed(stageId, stageAttemptId, partitionIndex, e);
            } finally {
                TaskExecutionEnvironment.clear();
            }
        });
    }

    @Override
    public void removeRdd(int rddId) {
        blockManager.removeRdd(rddId);
    }

    @Override
    public void close() {
        executor.shutdown();
        blockManager.clear();
    }
}

package com.sparklearn;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * 本地版 SchedulerBackend：Task 交给 Driver 进程里的线程池执行。
 *
 * <p>Task 就是内存里的对象，不经过序列化；任务尝试号原样传给
 * {@code task.run(taskAttempt)}，供 TaskContext 和 shuffle 文件命名使用。
 */
public final class LocalSchedulerBackend implements SchedulerBackend {

    private final ExecutorService executor;

    public LocalSchedulerBackend(int numberOfThreads) {
        if (numberOfThreads <= 0) {
            throw new IllegalArgumentException("numberOfThreads must be positive");
        }
        this.executor = Executors.newFixedThreadPool(numberOfThreads);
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
            try {
                Object result = task.run(taskAttempt);
                handler.taskSucceeded(stageId, stageAttemptId, partitionIndex, result);
            } catch (Throwable e) {
                handler.taskFailed(stageId, stageAttemptId, partitionIndex, e);
            }
        });
    }

    @Override
    public void close() {
        executor.shutdown();
    }
}

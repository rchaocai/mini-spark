package com.sparklearn;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * 单机多线程版 TaskScheduler。
 *
 * <p>它只负责执行：把一批 Task 包成一个 TaskSetManager 提交到线程池，
 * 立即返回。Task 失败的重试由 TaskSetManager 在这一层消化；
 * 消化不了的失败（Fetch 失败、重试耗尽）才通过
 * {@link TaskCompletionHandler} 回调上报 DAGScheduler。
 *
 * <p>这样 TaskScheduler 只管"执行"，DAGScheduler 只管"调度"与"容错"，
 * 两者通过回调解耦。
 */
public final class TaskScheduler implements AutoCloseable {

    private final ExecutorService executor;
    private final int maxTaskFailures;
    private final boolean verbose;

    public TaskScheduler(int numberOfThreads, int maxTaskFailures, boolean verbose) {
        if (numberOfThreads <= 0) {
            throw new IllegalArgumentException("numberOfThreads must be positive");
        }
        if (maxTaskFailures <= 0) {
            throw new IllegalArgumentException("maxTaskFailures must be positive");
        }
        this.executor = Executors.newFixedThreadPool(numberOfThreads);
        this.maxTaskFailures = maxTaskFailures;
        this.verbose = verbose;
    }

    /**
     * 把一批 Task 交给 TaskSetManager 并提交到线程池，立即返回（非阻塞）。
     *
     * @param tasks          要执行的 Task 列表（可只含缺失分区）
     * @param partitionIds   与 tasks 平行的分区编号数组，第 i 项对应 tasks 的第 i 个 Task
     * @param stageId        所属 Stage 编号
     * @param stageAttemptId 所属 Stage 尝试编号
     * @param handler        完成回调
     */
    public void submitTasks(
            List<? extends Callable<?>> tasks,
            int[] partitionIds,
            int stageId,
            int stageAttemptId,
            TaskCompletionHandler handler) {
        Objects.requireNonNull(tasks, "tasks");
        Objects.requireNonNull(partitionIds, "partitionIds");
        Objects.requireNonNull(handler, "handler");

        new TaskSetManager(
                executor, stageId, stageAttemptId, tasks, partitionIds,
                maxTaskFailures, handler, verbose)
                .submitAll();
    }

    @Override
    public void close() {
        executor.shutdown();
    }
}

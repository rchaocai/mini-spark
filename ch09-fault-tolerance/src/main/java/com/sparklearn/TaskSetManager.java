package com.sparklearn;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicIntegerArray;

/**
 * 一个 Stage 尝试所对应的一组 Task，以及它们的失败计数。
 *
 * <p>Task 级失败在这一层消化：普通异常重试同一个 Task，累计到
 * maxTaskFailures 次仍失败，才把整个 TaskSet 的失败上报给 DAGScheduler
 * （回调 {@link TaskCompletionHandler#taskSetFailed}）。换句话说，
 * 偶发的 Task 失败不会惊动 DAG 调度层。
 *
 * <p>FetchFailedException 是例外：它说明 shuffle 中间文件丢了，
 * 重试这个 Task 只会再读一次坏文件，因此不重试，直接上报
 * {@link TaskCompletionHandler#taskFailed}，由 DAGScheduler 决定
 * 回到哪个 Stage 重算。本 TaskSet 随之置为 zombie，不再接受新的重试。
 */
public final class TaskSetManager {

    private final ExecutorService executor;
    private final int stageId;
    private final int stageAttemptId;
    private final List<? extends Callable<?>> tasks;
    // 与 tasks 平行：第 i 个任务对应的真实分区编号。
    // 提交缺失分区时任务列表不再从 0 连号，不能用列表下标当分区号。
    private final int[] partitionIds;
    private final int maxTaskFailures;
    private final TaskCompletionHandler handler;
    private final boolean verbose;

    // "任务在列表里的位置 → 已失败次数"，由执行 Task 的线程池线程并发更新
    private final AtomicIntegerArray numFailures;
    // Fetch 失败后置位：同一 Stage 尝试的后续普通失败不再重试
    private volatile boolean zombie = false;

    TaskSetManager(
            ExecutorService executor,
            int stageId,
            int stageAttemptId,
            List<? extends Callable<?>> tasks,
            int[] partitionIds,
            int maxTaskFailures,
            TaskCompletionHandler handler,
            boolean verbose) {
        this.executor = Objects.requireNonNull(executor, "executor");
        if (maxTaskFailures <= 0) {
            throw new IllegalArgumentException("maxTaskFailures must be positive");
        }
        if (partitionIds.length != tasks.size()) {
            throw new IllegalArgumentException("partitionIds must match tasks");
        }
        this.stageId = stageId;
        this.stageAttemptId = stageAttemptId;
        this.tasks = List.copyOf(tasks);
        this.partitionIds = partitionIds.clone();
        this.maxTaskFailures = maxTaskFailures;
        this.handler = Objects.requireNonNull(handler, "handler");
        this.verbose = verbose;
        this.numFailures = new AtomicIntegerArray(tasks.size());
    }

    /**
     * 提交全部 Task。
     */
    void submitAll() {
        for (int taskIndex = 0; taskIndex < tasks.size(); taskIndex++) {
            submit(taskIndex);
        }
    }

    private void submit(int taskIndex) {
        executor.submit(() -> runTask(taskIndex));
    }

    private void runTask(int taskIndex) {
        int partitionIndex = partitionIds[taskIndex];
        try {
            Object result = tasks.get(taskIndex).call();
            handler.taskSucceeded(stageId, stageAttemptId, partitionIndex, result);
        } catch (Throwable error) {
            handleFailedTask(taskIndex, partitionIndex, error);
        }
    }

    private void handleFailedTask(int taskIndex, int partitionIndex, Throwable error) {
        if (error instanceof FetchFailedException) {
            zombie = true;
            handler.taskFailed(stageId, stageAttemptId, partitionIndex, error);
            return;
        }
        if (zombie) {
            return;
        }

        int failures = numFailures.incrementAndGet(taskIndex);
        if (failures >= maxTaskFailures) {
            handler.taskSetFailed(
                    stageId,
                    stageAttemptId,
                    "Task " + partitionIndex + " in stage " + stageId
                            + " failed " + failures + " times; most recent failure: "
                            + error.getMessage());
            return;
        }
        if (verbose) {
            System.out.println("  [TaskSetManager] Task(stage=" + stageId
                    + ", attempt=" + stageAttemptId
                    + ", partition=" + partitionIndex + ") 失败: "
                    + error.getMessage() + "，已失败 " + failures + "/"
                    + maxTaskFailures + " 次，重试");
        }
        submit(taskIndex);
    }
}

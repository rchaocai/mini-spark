package com.sparklearn.core.scheduler;

import com.sparklearn.core.shuffle.FetchFailedException;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicIntegerArray;

/**
 * 一个 Stage 尝试所对应的一组 Task，以及它们的失败计数和尝试号。
 *
 * <p>Task 级失败在这一层消化：Backend 只负责送出 Task、如实地把成功或失败
 * 回调上来（本类自身就是这层回调的接收方）；普通异常重试同一个 Task，
 * 累计到 maxTaskFailures 次仍失败，才把整个 TaskSet 的失败上报给 DAGScheduler
 * （回调 {@link TaskCompletionHandler#taskSetFailed}）。重试通过
 * {@link SchedulerBackend#submitTask} 送出，任务尝试号随重试递增——
 * 本地实现把它写进 TaskContext，集群实现用它轮换 Executor。
 *
 * <p>FetchFailedException 是例外：它说明 shuffle 中间文件丢了，
 * 重试这个 Task 只会再读一次坏文件，因此不重试，直接上报
 * {@link TaskCompletionHandler#taskFailed}，由 DAGScheduler 决定
 * 回到哪个 Stage 重算。本 TaskSet 随之置为 zombie，不再接受新的重试。
 */
public final class TaskSetManager implements TaskCompletionHandler {

    private final SchedulerBackend backend;
    private final int stageId;
    private final int stageAttemptId;
    private final List<? extends Task<?>> tasks;
    // 与 tasks 平行：第 i 个任务对应的真实分区编号。
    // 提交缺失分区时任务列表不再从 0 连号，不能用列表下标当分区号。
    private final int[] partitionIds;
    // 分区编号 → 任务在列表里的位置，失败回调据此找到计数槽位
    private final Map<Integer, Integer> partitionToIndex;
    private final int maxTaskFailures;
    private final TaskCompletionHandler handler;
    private final boolean verbose;

    // "任务在列表里的位置 → 已失败次数"，由回调线程并发更新
    private final AtomicIntegerArray numFailures;
    // "任务在列表里的位置 → 下一次送出使用的任务尝试号"
    private final AtomicIntegerArray taskAttempts;
    // Fetch 失败后置位：同一 Stage 尝试的后续普通失败不再重试
    private volatile boolean zombie = false;

    TaskSetManager(
            SchedulerBackend backend,
            int stageId,
            int stageAttemptId,
            List<? extends Task<?>> tasks,
            int[] partitionIds,
            int maxTaskFailures,
            TaskCompletionHandler handler,
            boolean verbose) {
        this.backend = Objects.requireNonNull(backend, "backend");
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
        this.partitionToIndex = new HashMap<>();
        for (int i = 0; i < partitionIds.length; i++) {
            partitionToIndex.put(partitionIds[i], i);
        }
        this.maxTaskFailures = maxTaskFailures;
        this.handler = Objects.requireNonNull(handler, "handler");
        this.verbose = verbose;
        this.numFailures = new AtomicIntegerArray(tasks.size());
        this.taskAttempts = new AtomicIntegerArray(tasks.size());
    }

    /**
     * 送出全部 Task，任务尝试号为 0。回调先回到本类，成功原样转发，
     * 失败进入 {@link #taskFailed} 的重试判定。
     */
    void submitAll() {
        for (int taskIndex = 0; taskIndex < tasks.size(); taskIndex++) {
            backend.submitTask(
                    tasks.get(taskIndex), stageId, stageAttemptId,
                    partitionIds[taskIndex], taskAttempts.get(taskIndex), this);
        }
    }

    @Override
    public void taskSucceeded(int stageId, int stageAttemptId, int partitionIndex, Object result) {
        handler.taskSucceeded(stageId, stageAttemptId, partitionIndex, result);
    }

    @Override
    public void taskFailed(int stageId, int stageAttemptId, int partitionIndex, Throwable error) {
        Integer taskIndex = partitionToIndex.get(partitionIndex);
        if (taskIndex == null) {
            return;
        }
        handleFailedTask(taskIndex, partitionIndex, error);
    }

    @Override
    public void taskSetFailed(int stageId, int stageAttemptId, String reason) {
        // TaskSet 的放弃只由本类判定后主动上报，Backend 不会回调这个方法
        throw new IllegalStateException("unexpected taskSetFailed callback");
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
        int nextAttempt = taskAttempts.incrementAndGet(taskIndex);
        if (verbose) {
            System.out.println("  [TaskSetManager] Task(stage=" + stageId
                    + ", attempt=" + stageAttemptId
                    + ", partition=" + partitionIndex + ", taskAttempt=" + nextAttempt
                    + ") 失败: " + error.getMessage() + "，已失败 " + failures + "/"
                    + maxTaskFailures + " 次，重试");
        }
        backend.submitTask(
                tasks.get(taskIndex), stageId, stageAttemptId,
                partitionIndex, nextAttempt, this);
    }
}

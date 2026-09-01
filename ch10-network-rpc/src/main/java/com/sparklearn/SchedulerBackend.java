package com.sparklearn;

import java.util.List;

/**
 * 把 Task 送出去的通道接口。
 *
 * <p>DAGScheduler 和 TaskScheduler 决定"跑什么"：切 Stage、挑缺失分区、
 * 计数重试。SchedulerBackend 决定"送到哪"：实现类要么把 Task 交给本地
 * 线程池（{@link LocalSchedulerBackend}），要么序列化后发给远端 Executor
 * （{@link NetworkSchedulerBackend}）。同一套调度逻辑，插上不同的 Backend
 * 就得到本地或集群两种运行模式。
 */
public interface SchedulerBackend extends AutoCloseable {

    /**
     * 把一批 Task 送出去，立即返回（非阻塞）。
     *
     * @param tasks          要执行的 Task 列表（可只含缺失分区）
     * @param partitionIds   与 tasks 平行的分区编号数组，第 i 项对应 tasks 的第 i 个 Task
     * @param stageId        所属 Stage 编号
     * @param stageAttemptId 所属 Stage 尝试编号
     * @param handler        完成回调
     */
    void submitTasks(
            List<? extends Task<?>> tasks,
            int[] partitionIds,
            int stageId,
            int stageAttemptId,
            TaskCompletionHandler handler);

    /**
     * 送出单个 Task，用于 TaskSetManager 的重试。使用显式分区编号和任务尝试号，
     * 重试分区 1 的 Task 时，回调里拿到的 partitionIndex 仍是 1，尝试号随重试递增。
     *
     * @param task            要执行的 Task
     * @param stageId         所属 Stage 编号
     * @param stageAttemptId  所属 Stage 尝试编号
     * @param partitionIndex  分区编号
     * @param taskAttempt     任务尝试号（第一次执行为 0，重试递增）
     * @param handler         完成回调
     */
    void submitTask(
            Task<?> task,
            int stageId,
            int stageAttemptId,
            int partitionIndex,
            int taskAttempt,
            TaskCompletionHandler handler);

    @Override
    void close();
}

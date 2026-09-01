package com.sparklearn.core.scheduler;

import com.sparklearn.core.storage.BlockManagerMaster;

import java.util.List;
import java.util.Objects;

/**
 * 任务调度层：DAGScheduler 的唯一下游。
 *
 * <p>它决定"跑什么"：每个 Stage 尝试的 Task 在这里组成一个
 * {@link TaskSetManager}，由后者做失败计数与重试。"送到哪"则交给
 * {@link SchedulerBackend}——本地线程池或远端 Executor，插上不同实现
 * 就切换运行模式，调度逻辑不变。
 */
public final class TaskScheduler implements AutoCloseable {

    private final SchedulerBackend backend;
    private final int maxTaskFailures;
    private final boolean verbose;

    public TaskScheduler(SchedulerBackend backend, int maxTaskFailures, boolean verbose) {
        this.backend = Objects.requireNonNull(backend, "backend");
        if (maxTaskFailures <= 0) {
            throw new IllegalArgumentException("maxTaskFailures must be positive");
        }
        this.maxTaskFailures = maxTaskFailures;
        this.verbose = verbose;
    }

    /**
     * 把一批 Task 组成 TaskSetManager 并送出，立即返回（非阻塞）。
     *
     * @param tasks          要执行的 Task 列表（可只含缺失分区）
     * @param partitionIds   与 tasks 平行的分区编号数组，第 i 项对应 tasks 的第 i 个 Task
     * @param stageId        所属 Stage 编号
     * @param stageAttemptId 所属 Stage 尝试编号
     * @param handler        最终完成回调（TaskSetManager 消化重试后仍失败的才到达这里）
     */
    public void submitTasks(
            List<? extends Task<?>> tasks,
            int[] partitionIds,
            int stageId,
            int stageAttemptId,
            TaskCompletionHandler handler) {
        Objects.requireNonNull(tasks, "tasks");
        Objects.requireNonNull(partitionIds, "partitionIds");
        Objects.requireNonNull(handler, "handler");

        new TaskSetManager(
                backend, stageId, stageAttemptId, tasks, partitionIds,
                maxTaskFailures, handler, verbose)
                .submitAll();
    }

    /**
     * 删除各执行端属于某个 RDD 的缓存块，转发给 Backend。
     */
    public void removeRdd(int rddId) {
        backend.removeRdd(rddId);
    }

    /**
     * 注入 Driver 端的 BlockManagerMaster，转发给 Backend。
     */
    public void setBlockManagerMaster(BlockManagerMaster master) {
        backend.setBlockManagerMaster(master);
    }

    @Override
    public void close() {
        backend.close();
    }
}

package com.sparklearn.core.scheduler;

import com.sparklearn.core.rdd.RDD;
import com.sparklearn.core.util.SerializableFunction;

import java.util.Iterator;

/**
 * DAGScheduler 处理的事件类型。
 *
 * <p>采用事件队列架构：任何线程都可以往队列里投递事件（比如 Task 完成、新 Job 提交），
 * 但只有 DAGScheduler 的单一事件循环线程会读取并处理它们。这样所有调度决策都不需要加锁。
 *
 * <p>Task 相关的事件都带 stageAttemptId：Fetch 失败会触发 Stage 的重新提交，
 * 旧尝试的 Task 结束得晚一些时，DAGScheduler 靠它识别并丢弃这些陈旧的 Fetch 失败。
 *
 * @see DAGScheduler
 */
public sealed interface DAGSchedulerEvent {

    /**
     * 新作业提交：把最终 RDD 和处理函数交给 DAGScheduler。
     *
     * @param rdd               最终 RDD
     * @param partitionFunction 每个分区的处理函数（SerializableFunction 以便跨 JVM 发送）
     * @param jobId             作业编号（同时作为优先级，越小越先）
     * @param waiter            等待结果的 JobWaiter
     */
    record JobSubmitted(
            RDD<?> rdd,
            SerializableFunction<Iterator<?>, ?> partitionFunction,
            int jobId,
            JobListener waiter
    ) implements DAGSchedulerEvent {
    }

    /**
     * 一个 Task 成功完成。
     *
     * @param stageId         所属 Stage
     * @param stageAttemptId  所属 Stage 尝试编号
     * @param partitionIndex  分区编号
     * @param result          Task 的返回值（ShuffleMapTask 为 MapOutputStatus，ResultTask 为分区结果）
     */
    record TaskCompleted(
            int stageId,
            int stageAttemptId,
            int partitionIndex,
            Object result
    ) implements DAGSchedulerEvent {
    }

    /**
     * 一个 Task 因 Fetch 失败而结束（shuffle 中间文件读取失败）。
     *
     * @param stageId         所属 Stage
     * @param stageAttemptId  所属 Stage 尝试编号
     * @param partitionIndex  分区编号
     * @param error           失败原因（FetchFailedException）
     */
    record TaskFailed(
            int stageId,
            int stageAttemptId,
            int partitionIndex,
            Throwable error
    ) implements DAGSchedulerEvent {
    }

    /**
     * 一组 Task 里的某个 Task 重试次数耗尽，整个 TaskSet 放弃。
     *
     * @param stageId         所属 Stage
     * @param stageAttemptId  所属 Stage 尝试编号
     * @param reason          放弃原因
     */
    record TaskSetFailed(
            int stageId,
            int stageAttemptId,
            String reason
    ) implements DAGSchedulerEvent {
    }

    /**
     * 延迟重提因 Fetch 失败而搁置的 Stage。
     *
     * <p>Fetch 失败发生时，同一 Stage 尝试的其它 Task 还在跑，它们的结果
     * 可能稍后才到达。等一小段时间再重提，这些结果就能先记入账本，
     * 新尝试只需要补真正的缺口。
     */
    record ResubmitFailedStages() implements DAGSchedulerEvent {
    }

    /**
     * 停止 DAGScheduler 的事件循环。
     */
    record StopDAGScheduler() implements DAGSchedulerEvent {
    }
}

package com.sparklearn.core.scheduler;

/**
 * Task 完成回调：TaskSetManager 在失败重试消化完毕后回调此接口。
 *
 * <p>DAGScheduler 实现此接口，在回调里把事件投回自己的事件队列，
 * 让事件循环线程串行处理所有状态变更。
 *
 * <p>Task 级的失败重试在 TaskSetManager 一侧消化，走不到这里的
 * taskFailed；taskFailed 只上报 TaskSetManager 无法处理的问题，
 * 即 FetchFailedException。整个 TaskSet 放弃时走 taskSetFailed。
 */
public interface TaskCompletionHandler {

    /**
     * Task 成功完成。
     *
     * @param stageId         所属 Stage
     * @param stageAttemptId  所属 Stage 尝试编号
     * @param partitionIndex  分区编号
     * @param result          Task 返回值
     */
    void taskSucceeded(int stageId, int stageAttemptId, int partitionIndex, Object result);

    /**
     * Task 因 Fetch 失败而结束（shuffle 中间文件读取失败）。
     *
     * @param stageId         所属 Stage
     * @param stageAttemptId  所属 Stage 尝试编号
     * @param partitionIndex  分区编号
     * @param error           失败原因（FetchFailedException）
     */
    void taskFailed(int stageId, int stageAttemptId, int partitionIndex, Throwable error);

    /**
     * 一组 Task 里的某个 Task 重试次数耗尽，整个 TaskSet 放弃。
     *
     * @param stageId         所属 Stage
     * @param stageAttemptId  所属 Stage 尝试编号
     * @param reason          放弃原因
     */
    void taskSetFailed(int stageId, int stageAttemptId, String reason);
}

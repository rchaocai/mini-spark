package com.sparklearn.core.scheduler;

import java.util.Iterator;
import com.sparklearn.core.util.SerializableFunction;

/**
 * 正在运行的作业：记录 jobId、finalStage、分区处理函数和等待结果的 listener。
 *
 * <p>它还按分区记录哪些结果已经交给 JobWaiter。ResultStage 以新尝试
 * 重跑时，已经完成的分区不再提交，JobWaiter 也不会收到重复结果。
 */
public final class ActiveJob {

    private final int jobId;
    private final Stage finalStage;
    private final SerializableFunction<Iterator<?>, ?> partitionFunction;
    private final JobListener waiter;
    private final boolean[] finished;

    // 只在 DAGScheduler 的事件循环线程里读写
    private int numFinished = 0;

    ActiveJob(
            int jobId,
            Stage finalStage,
            SerializableFunction<Iterator<?>, ?> partitionFunction,
            JobListener waiter) {
        this.jobId = jobId;
        this.finalStage = finalStage;
        this.partitionFunction = partitionFunction;
        this.waiter = waiter;
        this.finished = new boolean[finalStage.rdd().partitions().size()];
    }

    public int jobId() {
        return jobId;
    }

    public Stage finalStage() {
        return finalStage;
    }

    public SerializableFunction<Iterator<?>, ?> partitionFunction() {
        return partitionFunction;
    }

    public JobListener waiter() {
        return waiter;
    }

    public int numPartitions() {
        return finished.length;
    }

    public int numFinished() {
        return numFinished;
    }

    public boolean isFinished(int partitionIndex) {
        return finished[partitionIndex];
    }

    public void markFinished(int partitionIndex) {
        if (!finished[partitionIndex]) {
            finished[partitionIndex] = true;
            numFinished++;
        }
    }
}

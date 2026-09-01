package com.sparklearn;

import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * 最小版 SparkContext：保存调度器，并作为 action 进入 DAG 调度层的入口。
 *
 * <p>本章的变化：Task 失败上限传给 TaskScheduler——普通 Task 的重试由
 * TaskScheduler 一侧的 TaskSetManager 消化，DAGScheduler 不再参与。
 * 上限的含义是"最多尝试 N 次"，第一次执行也计入。
 *
 * <p>它还负责分配 shuffleId：每构造一条 ShuffleDependency 就领到一个
 * 全局唯一编号，DAGScheduler 用它缓存 ShuffleMapStage。
 */
public final class SparkContext implements AutoCloseable {

    private static final int DEFAULT_MAX_TASK_FAILURES = 4;

    private final TaskScheduler taskScheduler;
    private final DAGScheduler dagScheduler;
    private final AtomicInteger nextShuffleId = new AtomicInteger(0);

    public SparkContext(int numberOfThreads) {
        this(numberOfThreads, DEFAULT_MAX_TASK_FAILURES, false);
    }

    public SparkContext(int numberOfThreads, boolean verbose) {
        this(numberOfThreads, DEFAULT_MAX_TASK_FAILURES, verbose);
    }

    public SparkContext(
            int numberOfThreads,
            int maxTaskFailures,
            boolean verbose) {
        this.taskScheduler = new TaskScheduler(numberOfThreads, maxTaskFailures, verbose);
        this.dagScheduler = new DAGScheduler(taskScheduler, verbose);
        this.dagScheduler.start();
    }

    int newShuffleId() {
        return nextShuffleId.getAndIncrement();
    }

    public <T> RDD<T> parallelize(List<T> data, int numberOfPartitions) {
        return new ListRDD<>(this, data, numberOfPartitions);
    }

    public <T, U> List<U> runJob(
            RDD<T> rdd,
            Function<Iterator<T>, U> partitionFunction) {
        Objects.requireNonNull(rdd, "rdd");
        Objects.requireNonNull(partitionFunction, "partitionFunction");
        return dagScheduler.runJob(rdd, partitionFunction);
    }

    @Override
    public void close() {
        // 先停 DAGScheduler 事件循环（发 StopDAGScheduler 事件）
        dagScheduler.stop();
        // 再关 TaskScheduler 线程池
        taskScheduler.close();
    }
}

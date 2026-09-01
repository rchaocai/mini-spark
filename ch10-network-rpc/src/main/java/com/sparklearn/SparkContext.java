package com.sparklearn;

import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 最小版 SparkContext：保存调度器，并作为 action 进入 DAG 调度层的入口。
 *
 * <p>本章的分层：DAGScheduler 只跟 {@link TaskScheduler} 打交道；TaskScheduler
 * 决定"跑什么"（失败计数与重试在它的 TaskSetManager 里），"送到哪"交给
 * {@link SchedulerBackend}——构造时插上 {@link LocalSchedulerBackend} 就是
 * 本地模式，插上 {@link NetworkSchedulerBackend} 就是集群模式。
 *
 * <p>它还负责分配 shuffleId：每构造一条 ShuffleDependency 就领到一个全局
 * 唯一编号，DAGScheduler 用它缓存 ShuffleMapStage，网络版也靠它定位
 * 丢失输出所属的 Stage。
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
        this(new LocalSchedulerBackend(numberOfThreads), maxTaskFailures, verbose);
    }

    public SparkContext(SchedulerBackend backend, boolean verbose) {
        this(backend, DEFAULT_MAX_TASK_FAILURES, verbose);
    }

    public SparkContext(
            SchedulerBackend backend,
            int maxTaskFailures,
            boolean verbose) {
        this.taskScheduler = new TaskScheduler(
                Objects.requireNonNull(backend, "backend"), maxTaskFailures, verbose);
        this.dagScheduler = new DAGScheduler(taskScheduler, verbose);
        this.dagScheduler.start();
    }

    int newShuffleId() {
        return nextShuffleId.getAndIncrement();
    }

    public <T> RDD<T> parallelize(List<T> data, int numberOfPartitions) {
        return new ListRDD<>(this, data, numberOfPartitions);
    }

    public <T> RDD<T> parallelize(
            List<T> data,
            int numberOfPartitions,
            List<List<String>> preferredLocations) {
        return new ListRDD<>(
                this,
                data,
                numberOfPartitions,
                preferredLocations);
    }

    public <T, U> List<U> runJob(
            RDD<T> rdd,
            SerializableFunction<Iterator<T>, U> partitionFunction) {
        Objects.requireNonNull(rdd, "rdd");
        Objects.requireNonNull(partitionFunction, "partitionFunction");
        return dagScheduler.runJob(rdd, partitionFunction);
    }

    @Override
    public void close() {
        // 先停 DAGScheduler 事件循环（发 StopDAGScheduler 事件）
        dagScheduler.stop();
        // 再关底层 Backend 的线程池
        taskScheduler.close();
    }
}

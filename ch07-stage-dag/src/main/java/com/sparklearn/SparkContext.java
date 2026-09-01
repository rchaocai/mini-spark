package com.sparklearn;

import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * 最小版 SparkContext：保存调度器，并作为 action 进入 DAG 调度层的入口。
 *
 * <p>它还负责分配 shuffleId：每构造一条 ShuffleDependency，就领到一个
 * 全局唯一的编号。DAGScheduler 用这个编号缓存 Stage——同一个 shuffle
 * 不管被多少个 action 触发，对应的 ShuffleMapStage 只有一个。
 */
public final class SparkContext implements AutoCloseable {

    private final TaskScheduler taskScheduler;
    private final DAGScheduler dagScheduler;
    private final AtomicInteger nextShuffleId = new AtomicInteger(0);

    public SparkContext(int numberOfThreads) {
        this(numberOfThreads, false);
    }

    public SparkContext(int numberOfThreads, boolean verbose) {
        this.taskScheduler = new TaskScheduler(numberOfThreads);
        this.dagScheduler = new DAGScheduler(verbose);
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
        return dagScheduler.runJob(rdd, taskScheduler, partitionFunction);
    }

    @Override
    public void close() {
        taskScheduler.close();
    }
}

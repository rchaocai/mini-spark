package com.sparklearn;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * DAGScheduler：沿 RDD 血缘回溯，遇到 ShuffleDependency 就切出新的 Stage。
 *
 * <p>DAGScheduler 决定哪些 Stage 必须先完成，并为 Stage 的分区创建 Task；
 * TaskScheduler 只负责把这些 Task 提交到线程池。
 *
 * <p>同一个 shuffle 只会有一个 ShuffleMapStage：shuffleId 到 Stage 的映射
 * 存在 {@link #shuffleToMapStage} 里，构造 Stage 树时先查缓存。一个
 * ShuffleMapStage 跑完之后，中间文件留在磁盘上；后续的 action 再触发
 * 同一个 shuffle，直接复用这些文件，不再重算。
 */
public final class DAGScheduler {

    private final AtomicInteger nextStageId = new AtomicInteger(0);
    private final boolean verbose;

    // shuffleId → ShuffleMapStage，同一个 shuffle 永远对应同一个 Stage
    private final Map<Integer, Stage> shuffleToMapStage = new HashMap<>();
    // 已经跑完的 Stage，中间文件已在磁盘上
    private final Set<Integer> completedStages = new HashSet<>();

    public DAGScheduler() {
        this(false);
    }

    public DAGScheduler(boolean verbose) {
        this.verbose = verbose;
    }

    /**
     * 为最终 RDD 创建 ResultStage，并递归找出它依赖的 ShuffleMapStage。
     */
    Stage createResultStage(RDD<?> finalRdd) {
        Objects.requireNonNull(finalRdd, "finalRdd");
        return newResultStage(finalRdd);
    }

    public <T, U> List<U> runJob(
            RDD<T> finalRdd,
            TaskScheduler taskScheduler,
            Function<Iterator<T>, U> partitionFunction) {
        Objects.requireNonNull(finalRdd, "finalRdd");
        Objects.requireNonNull(taskScheduler, "taskScheduler");
        Objects.requireNonNull(partitionFunction, "partitionFunction");

        Stage finalStage = createResultStage(finalRdd);
        if (verbose) {
            System.out.println("Stage 划分结果:");
            printStage(finalStage, 0);
        }
        return runJob(finalStage, taskScheduler, partitionFunction);
    }

    @SuppressWarnings("unchecked")
    private <T, U> List<U> runJob(
            Stage finalStage,
            TaskScheduler taskScheduler,
            Function<Iterator<T>, U> partitionFunction) {
        Objects.requireNonNull(finalStage, "finalStage");
        Objects.requireNonNull(taskScheduler, "taskScheduler");
        Objects.requireNonNull(partitionFunction, "partitionFunction");
        if (finalStage.shuffleMap()) {
            throw new IllegalArgumentException("finalStage must be a ResultStage");
        }

        return submitStage(finalStage, taskScheduler, partitionFunction);
    }

    private Stage newResultStage(RDD<?> rdd) {
        List<Stage> parents = getParentStages(rdd);
        return new Stage(
                nextStageId.getAndIncrement(),
                rdd,
                false,
                parents,
                Optional.empty());
    }

    /**
     * 取出这条宽依赖对应的 ShuffleMapStage；缓存里没有才创建。
     */
    private Stage getShuffleMapStage(ShuffleDependency<?, ?> dependency) {
        return shuffleToMapStage.computeIfAbsent(
                dependency.shuffleId(),
                id -> newShuffleMapStage(dependency));
    }

    private Stage newShuffleMapStage(ShuffleDependency<?, ?> dependency) {
        List<Stage> parents = getParentStages(dependency.rdd());
        return new Stage(
                nextStageId.getAndIncrement(),
                dependency.rdd(),
                true,
                parents,
                Optional.of(dependency));
    }

    /**
     * 从当前 RDD 往父 RDD 走。窄依赖继续走；宽依赖停下来，变成父 Stage。
     */
    private List<Stage> getParentStages(RDD<?> rdd) {
        Set<Stage> parents = new LinkedHashSet<>();
        Set<RDD<?>> visited = new HashSet<>();
        visit(rdd, parents, visited);
        return List.copyOf(parents);
    }

    private void visit(RDD<?> rdd, Set<Stage> parents, Set<RDD<?>> visited) {
        if (!visited.add(rdd)) {
            return;
        }

        for (Dependency<?> dependency : rdd.dependencies()) {
            if (dependency instanceof ShuffleDependency<?, ?> shuffleDependency) {
                parents.add(getShuffleMapStage(shuffleDependency));
            } else {
                visit(dependency.rdd(), parents, visited);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private <T, U> List<U> submitStage(
            Stage stage,
            TaskScheduler taskScheduler,
            Function<Iterator<T>, U> partitionFunction) {
        for (Stage parent : stage.parents()) {
            submitShuffleMapStage(parent, taskScheduler);
        }

        if (verbose) {
            System.out.println("提交 " + stage);
        }
        return submitMissingTasks(stage, taskScheduler, partitionFunction);
    }

    private void submitShuffleMapStage(Stage stage, TaskScheduler taskScheduler) {
        if (completedStages.contains(stage.id())) {
            if (verbose) {
                System.out.println("跳过 " + stage + "（中间文件已在磁盘上）");
            }
            return;
        }
        if (!stage.shuffleMap()) {
            throw new IllegalArgumentException("stage must be a ShuffleMapStage");
        }

        for (Stage parent : stage.parents()) {
            submitShuffleMapStage(parent, taskScheduler);
        }

        if (verbose) {
            System.out.println("提交 " + stage);
        }
        submitMissingTasks(stage, taskScheduler);
        completedStages.add(stage.id());
        if (verbose) {
            System.out.println("  shuffle map 输出已写入磁盘");
        }
    }

    @SuppressWarnings("unchecked")
    private <T, U> List<U> submitMissingTasks(
            Stage stage,
            TaskScheduler taskScheduler,
            Function<Iterator<T>, U> partitionFunction) {
        if (stage.shuffleMap()) {
            throw new IllegalArgumentException("result stage expected");
        }
        if (verbose) {
            System.out.println("  提交 ResultStage 的分区任务");
        }
        RDD<T> rdd = (RDD<T>) stage.rdd();
        List<ResultTask<T, U>> tasks = new ArrayList<>();
        for (Partition partition : rdd.partitions()) {
            tasks.add(new ResultTask<>(
                    rdd, partition, partitionFunction, verbose));
        }
        return taskScheduler.submitTasks(tasks);
    }

    private void submitMissingTasks(Stage stage, TaskScheduler taskScheduler) {
        if (!stage.shuffleMap()) {
            throw new IllegalArgumentException("shuffle map stage expected");
        }
        ShuffleDependency<?, ?> dependency = stage.shuffleDependency()
                .orElseThrow(() -> new IllegalStateException("missing shuffle dependency"));
        submitShuffleMapTasks(stage, taskScheduler, dependency);
    }

    @SuppressWarnings("unchecked")
    private <K, V> void submitShuffleMapTasks(
            Stage stage,
            TaskScheduler taskScheduler,
            ShuffleDependency<K, V> dependency) {
        RDD<KeyValuePair<K, V>> rdd =
                (RDD<KeyValuePair<K, V>>) stage.rdd();
        List<ShuffleMapTask<K, V>> tasks = new ArrayList<>();
        for (Partition partition : rdd.partitions()) {
            tasks.add(new ShuffleMapTask<>(rdd, partition, dependency));
        }
        taskScheduler.submitTasks(tasks);
    }

    private void printStage(Stage stage, int indent) {
        System.out.println("  ".repeat(indent) + stage);
        for (Stage parent : stage.parents()) {
            printStage(parent, indent + 1);
        }
    }
}

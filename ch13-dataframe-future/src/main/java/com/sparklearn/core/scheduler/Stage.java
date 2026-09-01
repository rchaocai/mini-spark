package com.sparklearn.core.scheduler;

import com.sparklearn.core.Partition;
import com.sparklearn.core.ShuffleDependency;
import com.sparklearn.core.rdd.RDD;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * DAGScheduler 沿 Shuffle 边界切出来的执行阶段。
 *
 * <p>Stage 内部只有窄依赖，可以流水线执行；Stage 之间隔着 ShuffleDependency，
 * 父 Stage 必须先把中间文件写好，子 Stage 才能读取。
 *
 * <p>一个 Stage 可能被执行多次，每执行一次称为一次尝试（attempt），
 * {@link #latestAttemptId} 随之递增。DAGScheduler 用它过滤陈旧的 Fetch 失败：
 * 旧尝试的 Task 再报 Fetch 失败，也不应再次触发恢复。
 *
 * <p>ShuffleMapStage 还记着哪些分区的输出已经写在磁盘上（availableOutputs）。
 * 输出可用的分区不需要重算——这既决定了一个 Stage 是否"已完成"，
 * 也决定了 Fetch 失败后要重算哪些分区。
 */
public final class Stage {

    /**
     * 一个 Stage 连续 Fetch 失败的尝试次数上限，超过就放弃恢复、失败作业。
     */
    public static final int MAX_CONSECUTIVE_FETCH_FAILURES = 4;

    private final int id;
    private final RDD<?> rdd;
    private final boolean shuffleMap;
    private final List<Stage> parents;
    private final Optional<ShuffleDependency<?, ?>> shuffleDependency;
    private final int firstJobId;

    // 以下可变状态只在 DAGScheduler 的事件循环线程里读写
    private int nextAttemptId = 0;
    private int latestAttemptId = 0;
    private final Set<Integer> availableOutputs = new HashSet<>();
    private final Set<Integer> fetchFailedAttemptIds = new HashSet<>();

    Stage(
            int id,
            RDD<?> rdd,
            boolean shuffleMap,
            List<Stage> parents,
            Optional<ShuffleDependency<?, ?>> shuffleDependency,
            int firstJobId) {
        this.id = id;
        this.rdd = rdd;
        this.shuffleMap = shuffleMap;
        this.parents = List.copyOf(parents);
        this.shuffleDependency = shuffleDependency == null
                ? Optional.empty()
                : shuffleDependency;
        this.firstJobId = firstJobId;
    }

    public int id() {
        return id;
    }

    public RDD<?> rdd() {
        return rdd;
    }

    public boolean shuffleMap() {
        return shuffleMap;
    }

    public List<Stage> parents() {
        return parents;
    }

    public Optional<ShuffleDependency<?, ?>> shuffleDependency() {
        return shuffleDependency;
    }

    /**
     * 第一次创建这个 Stage 的 Job 编号，FIFO 调度时小的先跑。
     */
    public int firstJobId() {
        return firstJobId;
    }

    public int latestAttemptId() {
        return latestAttemptId;
    }

    /**
     * 开启新一次尝试，返回新的尝试编号（第一次尝试编号为 0）。
     */
    public int makeNewStageAttempt() {
        latestAttemptId = nextAttemptId;
        nextAttemptId++;
        return latestAttemptId;
    }

    /**
     * ShuffleMapStage 的全部分区输出都在磁盘上，子 Stage 可以直接读取。
     */
    public boolean isAvailable() {
        return shuffleMap && availableOutputs.size() == rdd.partitions().size();
    }

    public void addAvailableOutput(int partitionIndex) {
        if (!shuffleMap) {
            throw new IllegalStateException("ResultStage 没有 shuffle 输出");
        }
        availableOutputs.add(partitionIndex);
    }

    public void removeAvailableOutput(int partitionIndex) {
        availableOutputs.remove(partitionIndex);
    }

    /**
     * ShuffleMapStage 里输出还没写好的分区。
     */
    public List<Integer> findMissingPartitions() {
        if (!shuffleMap) {
            throw new IllegalStateException("ResultStage 的缺失分区由 ActiveJob 记录");
        }
        List<Integer> missing = new ArrayList<>();
        for (Partition partition : rdd.partitions()) {
            if (!availableOutputs.contains(partition.index())) {
                missing.add(partition.index());
            }
        }
        return missing;
    }

    /**
     * 记录一次 Fetch 失败的尝试编号；不同尝试的失败累计到上限时返回 true。
     * 同一尝试里多个 Task 同时 Fetch 失败只记一次。
     */
    public boolean failedOnFetchAndShouldAbort(int stageAttemptId) {
        fetchFailedAttemptIds.add(stageAttemptId);
        return fetchFailedAttemptIds.size() >= MAX_CONSECUTIVE_FETCH_FAILURES;
    }

    /**
     * Stage 成功完成后清空失败记录，让计数只约束"连续"失败。
     */
    public void clearFailures() {
        fetchFailedAttemptIds.clear();
    }

    public String typeName() {
        return shuffleMap ? "ShuffleMapStage" : "ResultStage";
    }

    @Override
    public String toString() {
        return typeName() + " " + id
                + " (rdd=" + rdd.getClass().getSimpleName()
                + ", parents=" + parents.stream().map(Stage::id).toList()
                + ", firstJobId=" + firstJobId
                + ")";
    }
}

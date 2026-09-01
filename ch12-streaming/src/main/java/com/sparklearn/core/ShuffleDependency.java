package com.sparklearn.core;

import com.sparklearn.core.rdd.RDD;
import com.sparklearn.core.scheduler.MapOutputStatus;
import com.sparklearn.core.util.SerializableBinaryOperator;

import java.io.File;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Shuffle 依赖：子分区会读取多个父分区写出的 shuffle 结果。
 *
 * <p>它描述写 shuffle 文件所需的信息。DAGScheduler 遇到这条依赖时，
 * 会为父 RDD 的每个分区创建 ShuffleMapTask。
 *
 * <p>shuffleId 在构造时从 SparkContext 领取，全局唯一。DAGScheduler 拿它做
 * shuffle 到 Stage 的映射（同一个 shuffle 永远对应同一个 ShuffleMapStage）；
 * 网络版里它还是容错的稳定标识——Fetch 失败的异常经过 Socket 序列化一来
 * 一回，只有这个编号不会失效。
 *
 * @param <K> 键类型
 * @param <V> 值类型
 */
public final class ShuffleDependency<K, V> implements Dependency<KeyValuePair<K, V>> {

    private final RDD<KeyValuePair<K, V>> rdd;
    private final int shuffleId;
    private final int numReducePartitions;
    private final File shuffleDir;
    private final SerializableBinaryOperator<V> reduceFunc;
    private final Map<Integer, MapOutputStatus> mapOutputStatuses =
            new ConcurrentHashMap<>();

    public ShuffleDependency(
            int shuffleId,
            RDD<KeyValuePair<K, V>> rdd,
            int numReducePartitions,
            File shuffleDir,
            SerializableBinaryOperator<V> reduceFunc) {
        this.rdd = Objects.requireNonNull(rdd, "rdd");
        if (shuffleId < 0) {
            throw new IllegalArgumentException("shuffleId must not be negative");
        }
        this.shuffleId = shuffleId;
        if (numReducePartitions <= 0) {
            throw new IllegalArgumentException("numReducePartitions must be positive");
        }
        this.numReducePartitions = numReducePartitions;
        this.shuffleDir = Objects.requireNonNull(shuffleDir, "shuffleDir");
        this.reduceFunc = Objects.requireNonNull(reduceFunc, "reduceFunc");
    }

    @Override
    public RDD<KeyValuePair<K, V>> rdd() {
        return rdd;
    }

    /**
     * Reduce 分区数，也就是每个 Map 分区要写出的文件个数。
     */
    public int numReducePartitions() {
        return numReducePartitions;
    }

    public int shuffleId() {
        return shuffleId;
    }

    public File shuffleDir() {
        return shuffleDir;
    }

    public SerializableBinaryOperator<V> reduceFunc() {
        return reduceFunc;
    }

    /**
     * 按 key.hashCode() 把记录放进 [0, numPartitions) 的桶里。
     */
    public int partition(Object key) {
        return (key.hashCode() & Integer.MAX_VALUE) % numReducePartitions;
    }

    public File mapOutputFile(int mapId, int reduceId) {
        return new File(shuffleDir, "map_" + mapId + "_reduce_" + reduceId);
    }

    public void registerMapOutput(MapOutputStatus status) {
        Objects.requireNonNull(status, "status");
        mapOutputStatuses.put(status.mapId(), status);
    }

    public MapOutputStatus mapOutputStatus(int mapId) {
        return mapOutputStatuses.get(mapId);
    }

    public void unregisterMapOutput(int mapId) {
        mapOutputStatuses.remove(mapId);
    }
}

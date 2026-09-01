package com.sparklearn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

final class DAGSchedulerTest {

    @Test
    void reduceByKeyIsSplitIntoShuffleMapStageAndResultStage() {
        try (SparkContext sc = new SparkContext(2)) {
            RDD<KeyValuePair<String, Integer>> source = newSourceRdd(sc);
            MapPartitionsRDD<KeyValuePair<String, Integer>, KeyValuePair<String, Integer>> mapped =
                    source.map(Function.identity());
            ShuffledRDD<String, Integer> shuffled = mapped.reduceByKey(Integer::sum, 2);

            Stage finalStage = new DAGScheduler().createResultStage(shuffled);

            assertFalse(finalStage.shuffleMap());
            assertSame(shuffled, finalStage.rdd());
            assertEquals(1, finalStage.parents().size());

            Stage parent = finalStage.parents().get(0);
            assertTrue(parent.shuffleMap());
            assertSame(mapped, parent.rdd());
            assertEquals(0, parent.parents().size());
        }
    }

    @Test
    void sameShuffleDependencyMapsToTheSameShuffleMapStage() {
        try (SparkContext sc = new SparkContext(2)) {
            ShuffledRDD<String, Integer> shuffled = newSourceRdd(sc)
                    .map(Function.identity())
                    .reduceByKey(Integer::sum, 2);

            DAGScheduler dagScheduler = new DAGScheduler();
            Stage first = dagScheduler.createResultStage(shuffled);
            Stage second = dagScheduler.createResultStage(shuffled);

            assertNotSame(first, second);
            assertSame(first.parents().get(0), second.parents().get(0));
        }
    }

    @Test
    void secondActionOnTheSameShuffleSkipsTheMapStage() {
        AtomicIntegerArray computeCounts = new AtomicIntegerArray(3);
        try (SparkContext sc = new SparkContext(2)) {
            RDD<KeyValuePair<String, Integer>> counted =
                    new CountingRDD<>(newSourceRdd(sc), computeCounts);
            ShuffledRDD<String, Integer> shuffled = counted.reduceByKey(Integer::sum, 2);

            assertEquals(Map.of(
                    "hello", 4,
                    "world", 2,
                    "spark", 2,
                    "java", 1), toMap(shuffled.collect()));
            assertEquals(Map.of(
                    "hello", 4,
                    "world", 2,
                    "spark", 2,
                    "java", 1), toMap(shuffled.collect()));

            cleanup(shuffled.shuffleDir());
        }

        // 两次 action，每个 Map 分区只计算一次
        assertEquals(1, computeCounts.get(0));
        assertEquals(1, computeCounts.get(1));
        assertEquals(1, computeCounts.get(2));
    }

    @Test
    void collectActionMaterializesShuffleBeforeCollectingResult() {
        try (SparkContext sc = new SparkContext(2)) {
            ShuffledRDD<String, Integer> shuffled = newSourceRdd(sc)
                    .map(Function.identity())
                    .reduceByKey(Integer::sum, 2);

            assertEquals(0, countFiles(shuffled.shuffleDir()));

            Map<String, Integer> result = toMap(shuffled.collect());

            assertEquals(Map.of(
                    "hello", 4,
                    "world", 2,
                    "spark", 2,
                    "java", 1), result);
            assertEquals(6, countFiles(shuffled.shuffleDir()));
            cleanup(shuffled.shuffleDir());
        }
    }

    @Test
    void resultTasksApplyTheActionFunctionPerPartition() {
        try (SparkContext sc = new SparkContext(3)) {
            RDD<Integer> rdd = sc.parallelize(List.of(1, 2, 3, 4, 5), 3);

            assertEquals(5, rdd.count());
            assertEquals(15, rdd.reduce(Integer::sum));
        }
    }

    private static RDD<KeyValuePair<String, Integer>> newSourceRdd(SparkContext sc) {
        List<KeyValuePair<String, Integer>> data = Arrays.asList(
                new KeyValuePair<>("hello", 1),
                new KeyValuePair<>("world", 1),
                new KeyValuePair<>("hello", 1),
                new KeyValuePair<>("spark", 1),
                new KeyValuePair<>("world", 1),
                new KeyValuePair<>("hello", 1),
                new KeyValuePair<>("java", 1),
                new KeyValuePair<>("spark", 1),
                new KeyValuePair<>("hello", 1));
        return sc.parallelize(data, 3);
    }

    private static Map<String, Integer> toMap(List<KeyValuePair<String, Integer>> values) {
        return values.stream().collect(Collectors.toMap(
                KeyValuePair::key,
                KeyValuePair::value));
    }

    private static int countFiles(File dir) {
        File[] files = dir.listFiles();
        return files == null ? 0 : files.length;
    }

    private static void cleanup(File dir) {
        File[] files = dir.listFiles();
        if (files != null) {
            for (File file : files) {
                file.delete();
            }
        }
        dir.delete();
    }

    /**
     * 测试用 RDD：数每个分区被计算了多少次。
     */
    private static final class CountingRDD<T> extends RDD<T> {

        private final RDD<T> parent;
        private final AtomicIntegerArray computeCounts;
        private final List<Dependency<?>> dependencies;

        private CountingRDD(RDD<T> parent, AtomicIntegerArray computeCounts) {
            super(parent.sparkContext());
            this.parent = parent;
            this.computeCounts = computeCounts;
            this.dependencies = List.of(new OneToOneDependency<>(parent));
        }

        @Override
        public List<Partition> partitions() {
            return parent.partitions();
        }

        @Override
        public Iterator<T> compute(Partition partition) {
            computeCounts.incrementAndGet(partition.index());
            return parent.iterator(partition);
        }

        @Override
        public List<Dependency<?>> dependencies() {
            return dependencies;
        }
    }
}

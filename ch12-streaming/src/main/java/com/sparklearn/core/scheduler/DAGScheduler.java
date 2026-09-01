package com.sparklearn.core.scheduler;

import com.sparklearn.core.Dependency;
import com.sparklearn.core.NarrowDependency;
import com.sparklearn.core.Partition;
import com.sparklearn.core.ShuffleDependency;
import com.sparklearn.core.rdd.RDD;
import com.sparklearn.core.shuffle.FetchFailedException;
import com.sparklearn.core.storage.BlockManagerMaster;
import com.sparklearn.core.storage.StorageLevel;
import com.sparklearn.core.util.SerializableFunction;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * DAGScheduler：沿 RDD 血缘回溯切分 Stage，并通过事件循环驱动 Stage 的提交、完成与容错。
 *
 * <p>容错分成两层，分别住在不同的组件里：
 *
 * <ul>
 *   <li><b>Task 层</b>——普通 Task 异常由 TaskScheduler 一侧的 TaskSetManager
 *       重试，重试耗尽才上报 {@link #handleTaskSetFailed}，整个 Stage 放弃、作业失败。
 *       DAGScheduler 从不重试单个 Task。</li>
 *   <li><b>Stage 层</b>——{@link FetchFailedException} 说明 shuffle 中间文件丢了。
 *       DAGScheduler 从输出记账里删掉丢失的 Map 分区，让父 Stage 只重算缺失的
 *       分区；同时给失败的 Stage 开一次新尝试（attemptId 递增），新尝试只跑
 *       还没有结果的分区，旧尝试的迟到 Fetch 失败按尝试号过滤丢弃。</li>
 * </ul>
 *
 * <p>无论 Backend 是本地线程池还是远端 Executor，DAGScheduler 都通过同一套
 * {@link TaskCompletionHandler} 回调驱动。提交 Task 时还会为每个分区计算
 * preferredLocations：缓存块在哪个 Executor，Task 就优先派到哪里。
 *
 * <p>所有调度状态的读写都发生在事件循环线程里，不需要加锁。
 */
public final class DAGScheduler implements TaskCompletionHandler {

    /**
     * Fetch 失败后延迟重提 Stage 的等待时间：让同一尝试里还在跑的
     * Task 先把结果（或失败）送达事件队列。
     */
    private static final long RESUBMIT_TIMEOUT_MILLIS = 200;

    private final TaskScheduler taskScheduler;
    private final boolean verbose;
    private final BlockManagerMaster blockManagerMaster;

    private final AtomicInteger nextStageId = new AtomicInteger(0);
    private final AtomicInteger nextJobId = new AtomicInteger(0);

    // 事件队列：任何线程都能 put，只有事件循环线程 take
    private final BlockingQueue<DAGSchedulerEvent> eventQueue = new LinkedBlockingQueue<>();

    // 定时投递 ResubmitFailedStages 事件
    private final ScheduledExecutorService messageScheduler =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "DAGScheduler-Resubmit");
                thread.setDaemon(true);
                return thread;
            });

    // Stage 状态机（用 stageId 索引）
    private final Set<Integer> waiting = new HashSet<>();
    private final Set<Integer> running = new HashSet<>();
    // 因 Fetch 失败搁置、等待延迟重提的 Stage
    private final Set<Integer> failed = new HashSet<>();
    // 彻底放弃的 Stage（重试耗尽或 Fetch 失败超限），不再参与调度
    private final Set<Integer> aborted = new HashSet<>();

    // stageId → Stage 对象
    private final Map<Integer, Stage> idToStage = new HashMap<>();
    // shuffleId → ShuffleMapStage，同一个 shuffle 永远对应同一个 Stage
    private final Map<Integer, Stage> shuffleToMapStage = new HashMap<>();
    // finalStageId → ActiveJob
    private final Map<Integer, ActiveJob> activeJobs = new HashMap<>();

    private Thread eventLoopThread;

    // ── 构造与生命周期 ──────────────────────────────────────────

    /**
     * 仅供 Stage 划分测试使用：不启动事件循环，不能 runJob。
     */
    public DAGScheduler() {
        this(null, false, null);
    }

    public DAGScheduler(
            TaskScheduler taskScheduler,
            boolean verbose,
            BlockManagerMaster blockManagerMaster) {
        this.taskScheduler = taskScheduler;
        this.verbose = verbose;
        this.blockManagerMaster = blockManagerMaster;
    }

    /**
     * 启动事件循环守护线程。
     */
    public void start() {
        Objects.requireNonNull(taskScheduler, "taskScheduler");
        eventLoopThread = new Thread(this::runEventLoop, "DAGScheduler");
        eventLoopThread.setDaemon(true);
        eventLoopThread.start();
    }

    /**
     * 停止事件循环线程。
     */
    public void stop() {
        putEvent(new DAGSchedulerEvent.StopDAGScheduler());
        messageScheduler.shutdownNow();
        if (eventLoopThread != null) {
            try {
                eventLoopThread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    // ── 对外接口 ────────────────────────────────────────────────

    /**
     * 为最终 RDD 创建 ResultStage（递归找出它依赖的 ShuffleMapStage）。
     * 仅供测试和内部使用，不经过事件循环。
     */
    public Stage createResultStage(RDD<?> finalRdd) {
        Objects.requireNonNull(finalRdd, "finalRdd");
        return newResultStage(finalRdd, 0);
    }

    /**
     * 异步提交一个作业，阻塞等待结果。
     */
    @SuppressWarnings("unchecked")
    public <T, U> List<U> runJob(
            RDD<T> rdd,
            SerializableFunction<Iterator<T>, U> partitionFunction) {
        Objects.requireNonNull(rdd, "rdd");
        Objects.requireNonNull(partitionFunction, "partitionFunction");
        Objects.requireNonNull(taskScheduler, "taskScheduler");

        int jobId = nextJobId.getAndIncrement();
        int numPartitions = rdd.partitions().size();
        JobWaiter<U> waiter = new JobWaiter<>(numPartitions);

        SerializableFunction<Iterator<?>, ?> erased =
                (SerializableFunction<Iterator<?>, ?>) (SerializableFunction<?, ?>) partitionFunction;
        putEvent(new DAGSchedulerEvent.JobSubmitted(rdd, erased, jobId, waiter));

        return waiter.awaitResult();
    }

    // ── TaskCompletionHandler：TaskSetManager 消化后的回调 ──────

    @Override
    public void taskSucceeded(int stageId, int stageAttemptId, int partitionIndex, Object result) {
        putEvent(new DAGSchedulerEvent.TaskCompleted(stageId, stageAttemptId, partitionIndex, result));
    }

    @Override
    public void taskFailed(int stageId, int stageAttemptId, int partitionIndex, Throwable error) {
        putEvent(new DAGSchedulerEvent.TaskFailed(stageId, stageAttemptId, partitionIndex, error));
    }

    @Override
    public void taskSetFailed(int stageId, int stageAttemptId, String reason) {
        putEvent(new DAGSchedulerEvent.TaskSetFailed(stageId, stageAttemptId, reason));
    }

    private void putEvent(DAGSchedulerEvent event) {
        try {
            eventQueue.put(event);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ── 事件循环 ────────────────────────────────────────────────

    private void runEventLoop() {
        while (true) {
            try {
                DAGSchedulerEvent event = eventQueue.take();
                if (verbose) {
                    System.out.println("[DAGScheduler] 处理事件: " + event.getClass().getSimpleName());
                }
                if (processEvent(event)) {
                    return; // StopDAGScheduler
                }
                submitWaitingStages();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * 处理一个事件。返回 true 表示停止事件循环。
     */
    private boolean processEvent(DAGSchedulerEvent event) {
        if (event instanceof DAGSchedulerEvent.JobSubmitted e) {
            handleJobSubmitted(e.rdd(), e.partitionFunction(), e.jobId(), e.waiter());
            return false;
        } else if (event instanceof DAGSchedulerEvent.TaskCompleted e) {
            handleTaskCompleted(e.stageId(), e.stageAttemptId(), e.partitionIndex(), e.result());
            return false;
        } else if (event instanceof DAGSchedulerEvent.TaskFailed e) {
            handleTaskFailed(e.stageId(), e.stageAttemptId(), e.partitionIndex(), e.error());
            return false;
        } else if (event instanceof DAGSchedulerEvent.TaskSetFailed e) {
            handleTaskSetFailed(e.stageId(), e.reason());
            return false;
        } else if (event instanceof DAGSchedulerEvent.ResubmitFailedStages e) {
            handleResubmitFailedStages();
            return false;
        } else if (event instanceof DAGSchedulerEvent.StopDAGScheduler e) {
            for (ActiveJob job : activeJobs.values()) {
                job.waiter().jobFailed(new RuntimeException("SparkContext was shut down"));
            }
            activeJobs.clear();
            return true;
        } else {
            throw new IllegalStateException("Unknown event: " + event);
        }
    }

    // ── 事件处理 ────────────────────────────────────────────────

    private void handleJobSubmitted(
            RDD<?> rdd,
            SerializableFunction<Iterator<?>, ?> partitionFunction,
            int jobId,
            JobListener waiter) {
        Stage finalStage = newResultStage(rdd, jobId);
        ActiveJob job = new ActiveJob(jobId, finalStage, partitionFunction, waiter);
        activeJobs.put(finalStage.id(), job);

        if (verbose) {
            System.out.println("[DAGScheduler] 收到 Job " + jobId
                    + "，finalStage=" + finalStage
                    + "，优先级=" + jobId);
        }
        submitStage(finalStage);
    }

    private void handleTaskCompleted(
            int stageId,
            int stageAttemptId,
            int partitionIndex,
            Object result) {
        Stage stage = idToStage.get(stageId);
        if (stage == null) {
            return;
        }
        // 成功结果不按尝试号过滤：Fetch 失败搁置 Stage 后，旧尝试里还在跑的
        // Task 仍会把结果送达。账本（availableOutputs/job.finished）记入是
        // 幂等的，新尝试据此跳过已经有结果的分区。

        if (stage.shuffleMap()) {
            // ShuffleMapTask 的返回值是 MapOutputStatus：输出在哪、每个桶多大
            if (result instanceof MapOutputStatus status) {
                stage.shuffleDependency().ifPresent(
                        dependency -> dependency.registerMapOutput(status));
            }
            stage.addAvailableOutput(partitionIndex);
            if (stage.isAvailable() && running.contains(stageId)) {
                running.remove(stageId);
                stage.clearFailures();
                if (verbose) {
                    System.out.println("[DAGScheduler] " + stage + " 全部分区输出就绪");
                }
            }
            return;
        }

        ActiveJob job = activeJobs.get(stageId);
        if (job == null) {
            return;
        }
        if (job.isFinished(partitionIndex)) {
            // 重复完成了同一个分区（旧尝试与新尝试、或重试竞态），只记一次
            return;
        }
        job.markFinished(partitionIndex);
        job.waiter().taskSucceeded(partitionIndex, result);

        if (job.numFinished() == job.numPartitions()) {
            running.remove(stageId);
            stage.clearFailures();
            activeJobs.remove(stageId);
            if (verbose) {
                System.out.println("[DAGScheduler] " + stage + " 全部分区完成");
            }
        }
    }

    private void handleTaskFailed(int stageId, int stageAttemptId, int partitionIndex, Throwable error) {
        Stage stage = idToStage.get(stageId);
        if (stage == null) {
            return;
        }

        if (error instanceof FetchFailedException fetchFailure) {
            handleFetchFailure(stage, stageAttemptId, fetchFailure);
        } else {
            // TaskSetManager 只上报 Fetch 失败；走到这里的普通异常视为防御分支
            handleTaskSetFailed(stageId, "Unexpected task failure: " + error.getMessage());
        }
    }

    // ── 容错：TaskSet 放弃 ──────────────────────────────────────

    private void handleTaskSetFailed(int stageId, String reason) {
        Stage stage = idToStage.get(stageId);
        if (stage == null) {
            return;
        }
        abortStage(stage, reason);
    }

    /**
     * 放弃一个 Stage：不再参与调度，依赖它的作业宣告失败。
     */
    private void abortStage(Stage stage, String reason) {
        running.remove(stage.id());
        waiting.remove(stage.id());
        failed.remove(stage.id());
        aborted.add(stage.id());

        if (verbose) {
            System.out.println("[DAGScheduler] 放弃 " + stage + ": " + reason);
        }

        ActiveJob job = jobDependingOnStage(stage);
        if (job != null) {
            job.waiter().jobFailed(new IllegalStateException(reason));
            activeJobs.remove(job.finalStage().id());
        }
    }

    /**
     * 找到以给定 Stage（或其下游 Stage）为最终 Stage 的活跃作业。
     */
    private ActiveJob jobDependingOnStage(Stage stage) {
        for (ActiveJob job : activeJobs.values()) {
            if (stageDependsOn(job.finalStage(), stage.id())) {
                return job;
            }
        }
        return null;
    }

    private boolean stageDependsOn(Stage stage, int stageId) {
        if (stage.id() == stageId) {
            return true;
        }
        for (Stage parent : stage.parents()) {
            if (stageDependsOn(parent, stageId)) {
                return true;
            }
        }
        return false;
    }

    // ── 容错：Fetch 失败恢复 ───────────────────────────────────

    private void handleFetchFailure(
            Stage failedStage,
            int stageAttemptId,
            FetchFailedException failure) {
        // 旧尝试的 Fetch 失败：这个 Stage 已经重提了新尝试，丢弃
        if (stageAttemptId != failedStage.latestAttemptId()) {
            if (verbose) {
                System.out.println("[DAGScheduler] 忽略 " + failedStage + " 尝试 "
                        + stageAttemptId + " 的 Fetch 失败：已有更新的尝试 "
                        + failedStage.latestAttemptId());
            }
            return;
        }

        if (failedStage.failedOnFetchAndShouldAbort(stageAttemptId)) {
            abortStage(failedStage, failedStage + " 已连续 "
                    + Stage.MAX_CONSECUTIVE_FETCH_FAILURES + " 次 Fetch 失败，放弃恢复");
            return;
        }

        // 异常里的 dependency 经过 Socket 序列化是副本，对象引用已失效；
        // shuffleId 是稳定标识，凭它查缓存定位来源 Stage
        Stage mapStage = shuffleToMapStage.get(failure.dependency().shuffleId());
        if (mapStage == null) {
            throw new IllegalStateException("fetch failure does not belong to a known shuffle");
        }

        if (verbose) {
            System.out.println("  [Fetch 失败] " + failedStage.typeName() + " " + failedStage.id()
                    + " 尝试 " + stageAttemptId + " 的 Reduce 分区 " + failure.reduceId()
                    + " 读不到 Map 分区 " + failure.mapId() + " 的输出");
        }

        // 从两本账里都删掉丢失的分区：输出位置账本避免读到旧路径，调度账本让重提只补算它
        mapStage.removeAvailableOutput(failure.mapId());
        mapStage.shuffleDependency().ifPresent(
                dependency -> dependency.unregisterMapOutput(failure.mapId()));

        // 失败的 Stage 退出运行，与丢失输出的 mapStage 一起等延迟重提
        running.remove(failedStage.id());
        if (failed.isEmpty()) {
            // 同一尝试可能并发收到多个 Fetch 失败，只安排一次重提
            messageScheduler.schedule(
                    () -> putEvent(new DAGSchedulerEvent.ResubmitFailedStages()),
                    RESUBMIT_TIMEOUT_MILLIS,
                    TimeUnit.MILLISECONDS);
        }
        failed.add(failedStage.id());
        failed.add(mapStage.id());
    }

    /**
     * 延迟重提因 Fetch 失败搁置的 Stage。等待的这一小段时间里，
     * 旧尝试中还在跑的 Task 已经把结果送达，新尝试只补真正的缺口。
     */
    private void handleResubmitFailedStages() {
        if (failed.isEmpty()) {
            return;
        }
        if (verbose) {
            System.out.println("[DAGScheduler] 重提 Fetch 失败搁置的 Stage: " + failed);
        }
        List<Integer> toResubmit = new ArrayList<>(failed);
        failed.clear();
        toResubmit.sort(Comparator.comparingInt(id -> idToStage.get(id).firstJobId()));
        for (Integer stageId : toResubmit) {
            submitStage(idToStage.get(stageId));
        }
    }

    // ── Stage 状态机 ────────────────────────────────────────────

    /**
     * 提交一个 Stage：父 Stage 的输出都齐了，就提交缺失分区的 Task；否则放进 waiting。
     */
    private void submitStage(Stage stage) {
        int id = stage.id();
        if (waiting.contains(id) || running.contains(id) || failed.contains(id)
                || aborted.contains(id)) {
            return;
        }

        List<Stage> missing = getMissingParentStages(stage);

        if (missing.isEmpty()) {
            // 父 Stage 输出都可用，可以直接跑
            SerializableFunction<Iterator<?>, ?> func = null;
            if (!stage.shuffleMap()) {
                ActiveJob job = activeJobs.get(id);
                if (job != null) {
                    func = job.partitionFunction();
                }
            }
            submitMissingTasks(stage, func);
            running.add(id);
            if (verbose) {
                System.out.println("[DAGScheduler] 提交 " + stage
                        + " 尝试 " + stage.latestAttemptId() + " → running");
            }
        } else {
            // 有父 Stage 的输出不齐，先等待
            for (Stage parent : missing) {
                submitStage(parent);
            }
            waiting.add(id);
            if (verbose) {
                System.out.println("[DAGScheduler] " + stage + " → waiting（缺少 "
                        + missing.stream().map(Stage::id).toList() + " 的输出）");
            }
        }
    }

    /**
     * 每次事件处理完后调用：检查 waiting 的 Stage 是否可以推进。
     */
    private void submitWaitingStages() {
        if (waiting.isEmpty()) {
            return;
        }
        // 按 firstJobId 排序（FIFO：jobId 小的先跑）
        List<Integer> sorted = new ArrayList<>(waiting);
        sorted.sort(Comparator.comparingInt(id -> idToStage.get(id).firstJobId()));
        waiting.clear();
        for (Integer stageId : sorted) {
            submitStage(idToStage.get(stageId));
        }
    }

    /**
     * 输出还不齐的父 Stage。
     */
    private List<Stage> getMissingParentStages(Stage stage) {
        return stage.parents().stream()
                .filter(p -> !p.isAvailable())
                .collect(Collectors.toList());
    }

    // ── Stage 划分 ─────────────────────────────────────────────

    private Stage newResultStage(RDD<?> rdd, int firstJobId) {
        List<Stage> parents = getParentStages(rdd, firstJobId);
        Stage stage = new Stage(
                nextStageId.getAndIncrement(),
                rdd,
                false,
                parents,
                Optional.empty(),
                firstJobId);
        idToStage.put(stage.id(), stage);
        return stage;
    }

    /**
     * 取出这条宽依赖对应的 ShuffleMapStage；缓存里没有才创建。
     * 缓存里的 Stage 保留第一次创建它的 Job 的优先级。
     */
    private Stage getShuffleMapStage(ShuffleDependency<?, ?> dependency, int firstJobId) {
        return shuffleToMapStage.computeIfAbsent(
                dependency.shuffleId(),
                id -> newShuffleMapStage(dependency, firstJobId));
    }

    private Stage newShuffleMapStage(ShuffleDependency<?, ?> dependency, int firstJobId) {
        List<Stage> parents = getParentStages(dependency.rdd(), firstJobId);
        Stage stage = new Stage(
                nextStageId.getAndIncrement(),
                dependency.rdd(),
                true,
                parents,
                Optional.of(dependency),
                firstJobId);
        idToStage.put(stage.id(), stage);
        return stage;
    }

    private List<Stage> getParentStages(RDD<?> rdd, int firstJobId) {
        Set<Stage> parents = new LinkedHashSet<>();
        Set<RDD<?>> visited = new HashSet<>();
        visit(rdd, parents, visited, firstJobId);
        return List.copyOf(parents);
    }

    private void visit(RDD<?> rdd, Set<Stage> parents, Set<RDD<?>> visited, int firstJobId) {
        if (!visited.add(rdd)) {
            return;
        }
        for (Dependency<?> dependency : rdd.dependencies()) {
            if (dependency instanceof ShuffleDependency<?, ?> shuffleDependency) {
                parents.add(getShuffleMapStage(shuffleDependency, firstJobId));
            } else {
                visit(dependency.rdd(), parents, visited, firstJobId);
            }
        }
    }

    // ── Task 提交 ───────────────────────────────────────────────

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void submitMissingTasks(
            Stage stage,
            SerializableFunction<Iterator<?>, ?> partitionFunction) {
        // 每次提交都开启新一次尝试；旧尝试的 Task 若还在跑，
        // 之后送达的 Fetch 失败会因尝试号过期被丢弃
        int attemptId = stage.makeNewStageAttempt();
        List<Integer> partitionsToCompute;

        if (stage.shuffleMap()) {
            ShuffleDependency dependency = stage.shuffleDependency()
                    .orElseThrow(() -> new IllegalStateException("missing shuffle dependency"));
            partitionsToCompute = stage.findMissingPartitions();

            RDD<?> rdd = stage.rdd();
            List tasks = new ArrayList<>();
            for (int partitionIndex : partitionsToCompute) {
                Partition partition = rdd.partitions().get(partitionIndex);
                List<String> locations = preferredLocationsFor(rdd, partitionIndex);
                tasks.add(new ShuffleMapTask(
                        stage.id(), rdd, partition, dependency, locations));
            }
            if (!tasks.isEmpty()) {
                if (verbose) {
                    System.out.println("[DAGScheduler] " + stage + " 尝试 " + attemptId
                            + " 提交 Map 分区 " + partitionsToCompute);
                }
                taskScheduler.submitTasks(
                        tasks, toIntArray(partitionsToCompute), stage.id(), attemptId, this);
            }
        } else {
            if (partitionFunction == null) {
                throw new IllegalStateException("ResultStage needs partitionFunction");
            }
            ActiveJob job = activeJobs.get(stage.id());
            partitionsToCompute = new ArrayList<>();
            for (int partitionIndex = 0; partitionIndex < job.numPartitions(); partitionIndex++) {
                if (!job.isFinished(partitionIndex)) {
                    partitionsToCompute.add(partitionIndex);
                }
            }

            RDD<?> rdd = stage.rdd();
            List tasks = new ArrayList<>();
            for (int partitionIndex : partitionsToCompute) {
                Partition partition = rdd.partitions().get(partitionIndex);
                List<String> locations = preferredLocationsFor(rdd, partitionIndex);
                tasks.add(new ResultTask(
                        stage.id(), rdd, partition, partitionFunction, verbose, locations));
            }
            if (!tasks.isEmpty()) {
                if (verbose) {
                    System.out.println("[DAGScheduler] " + stage + " 尝试 " + attemptId
                            + " 提交结果分区 " + partitionsToCompute);
                }
                taskScheduler.submitTasks(
                        tasks, toIntArray(partitionsToCompute), stage.id(), attemptId, this);
            }
        }
    }

    private static int[] toIntArray(List<Integer> values) {
        int[] result = new int[values.size()];
        for (int i = 0; i < values.size(); i++) {
            result[i] = values.get(i);
        }
        return result;
    }

    // ── 缓存感知的数据本地性 ───────────────────────────────────

    /**
     * 为某个 RDD 分区计算 Task 的 preferredLocations。
     *
     * <p>查找顺序：
     * <ol>
     *   <li>如果该 RDD 被缓存，查 BlockManagerMaster 里记录的缓存位置</li>
     *   <li>查 RDD 自身的偏好位置（如 ListRDD 的用户指定位置、FileRDD 的文件块位置）</li>
     *   <li>沿窄依赖向上递归，找第一个有缓存位置或偏好位置的祖先分区</li>
     * </ol>
     */
    private List<String> preferredLocationsFor(RDD<?> rdd, int partitionIndex) {
        return preferredLocationsFor(rdd, partitionIndex, new HashSet<>());
    }

    @SuppressWarnings("unchecked")
    private List<String> preferredLocationsFor(
            RDD<?> rdd,
            int partitionIndex,
            Set<Integer> visited) {
        if (!visited.add(rdd.id())) {
            return List.of();
        }

        // 1. 查缓存位置
        if (blockManagerMaster != null
                && rdd.getStorageLevel() != StorageLevel.NONE) {
            Set<String> cacheLocs =
                    blockManagerMaster.getLocations(rdd.id(), partitionIndex);
            if (!cacheLocs.isEmpty()) {
                return List.copyOf(cacheLocs);
            }
        }

        // 2. 查 RDD 自身偏好位置
        Partition partition = rdd.partitions().get(partitionIndex);
        List<String> rddPrefs = rdd.preferredLocations(partition);
        if (!rddPrefs.isEmpty()) {
            return rddPrefs;
        }

        // 3. 沿窄依赖向上递归
        for (Dependency<?> dependency : rdd.dependencies()) {
            if (dependency instanceof NarrowDependency<?> narrowDep) {
                List<Integer> parentIndices =
                        narrowDep.getParents(partitionIndex);
                for (int parentIndex : parentIndices) {
                    List<String> parentLocs =
                            preferredLocationsFor(narrowDep.rdd(), parentIndex, visited);
                    if (!parentLocs.isEmpty()) {
                        return parentLocs;
                    }
                }
            }
        }
        return List.of();
    }
}

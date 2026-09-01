package com.sparklearn.core.scheduler;

import com.sparklearn.core.rpc.RemoteTaskRequest;
import com.sparklearn.core.rpc.RemoteTaskResult;
import com.sparklearn.core.shuffle.FetchFailedException;
import com.sparklearn.core.storage.BlockManagerMaster;
import com.sparklearn.core.storage.RemoveRddRequest;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * 集群版 SchedulerBackend：Task 序列化后写进 Socket，由远端 Executor 进程执行。
 *
 * <p>它和 {@link LocalSchedulerBackend} 收到的是同一批 Task 对象；区别只是
 * 送法——本地实现把对象引用交给线程池，这里把对象变成字节流发给 Executor，
 * 再从响应里读回结果。
 *
 * <p>任务尝试号由 TaskSetManager 传入。选 Executor 时按
 * 「分区起点 + 任务尝试号」在列表里轮换：重试同一个 Task 时，尝试号已经
 * 递增，自然会落到下一个 Executor 上，避免反复撞同一个不可达地址。
 *
 * <p>缓存位置也在这一层回传：Executor 的响应里带着本次执行新写入的
 * 缓存块 BlockId，Backend 把它们记入 {@link BlockManagerMaster}，
 * 供 DAGScheduler 后续做缓存感知的本地性选择。
 */
public final class NetworkSchedulerBackend implements SchedulerBackend {

    private static final int CONNECT_TIMEOUT_MILLIS = 5_000;
    private static final int READ_TIMEOUT_MILLIS = 60_000;

    private final List<String> executorAddresses;
    private final ExecutorService clientPool;
    private volatile BlockManagerMaster blockManagerMaster;

    public NetworkSchedulerBackend(List<String> executorAddresses) {
        if (executorAddresses == null || executorAddresses.isEmpty()) {
            throw new IllegalArgumentException("executorAddresses must not be empty");
        }
        this.executorAddresses = List.copyOf(executorAddresses);
        this.clientPool = Executors.newFixedThreadPool(
                Math.max(1, executorAddresses.size() * 4));
    }

    @Override
    public void submitTasks(
            List<? extends Task<?>> tasks,
            int[] partitionIds,
            int stageId,
            int stageAttemptId,
            TaskCompletionHandler handler) {
        Objects.requireNonNull(tasks, "tasks");
        Objects.requireNonNull(partitionIds, "partitionIds");
        Objects.requireNonNull(handler, "handler");
        for (int i = 0; i < tasks.size(); i++) {
            submitTask(
                    tasks.get(i), stageId, stageAttemptId,
                    partitionIds[i], 0, handler);
        }
    }

    @Override
    public void submitTask(
            Task<?> task,
            int stageId,
            int stageAttemptId,
            int partitionIndex,
            int taskAttempt,
            TaskCompletionHandler handler) {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(handler, "handler");
        clientPool.submit(() -> {
            try {
                String executorAddress =
                        executorFor(task, partitionIndex, taskAttempt);
                RemoteTaskResult<?> response =
                        sendTask(executorAddress, task, taskAttempt);
                if (response.success()) {
                    if (blockManagerMaster != null
                            && !response.cachedBlocks().isEmpty()) {
                        blockManagerMaster.updateBlocks(
                                executorAddress, response.cachedBlocks());
                    }
                    handler.taskSucceeded(
                            stageId, stageAttemptId, partitionIndex, response.value());
                } else {
                    Throwable error = response.error();
                    if (error instanceof FetchFailedException fetchFailure) {
                        handler.taskFailed(
                                stageId, stageAttemptId, partitionIndex, fetchFailure);
                    } else {
                        handler.taskFailed(stageId, stageAttemptId, partitionIndex,
                                new IllegalStateException(
                                        error.getClass().getName()
                                                + ": " + error.getMessage(),
                                        error));
                    }
                }
            } catch (Throwable e) {
                handler.taskFailed(stageId, stageAttemptId, partitionIndex, e);
            }
        });
    }

    @Override
    public void removeRdd(int rddId) {
        for (String executorAddress : executorAddresses) {
            sendRemoveRdd(executorAddress, rddId);
        }
    }

    @Override
    public void setBlockManagerMaster(BlockManagerMaster master) {
        this.blockManagerMaster = master;
    }

    @Override
    public void close() {
        clientPool.shutdownNow();
    }

    private void sendRemoveRdd(String executorAddress, int rddId) {
        HostPort hostPort = HostPort.parse(executorAddress);
        try (Socket socket = new Socket()) {
            socket.connect(
                    new InetSocketAddress(hostPort.host(), hostPort.port()),
                    CONNECT_TIMEOUT_MILLIS);
            socket.setSoTimeout(READ_TIMEOUT_MILLIS);
            try (ObjectOutputStream out = new ObjectOutputStream(
                    new BufferedOutputStream(socket.getOutputStream()))) {
                out.flush();
                ObjectInputStream in = new ObjectInputStream(
                        new BufferedInputStream(socket.getInputStream()));
                out.writeObject(new RemoveRddRequest(rddId));
                out.flush();
                RemoteTaskResult<?> response =
                        (RemoteTaskResult<?>) in.readObject();
                if (!response.success()) {
                    throw new IllegalStateException(
                            "Executor 清理缓存失败: " + executorAddress,
                            response.error());
                }
            }
        } catch (IOException | ClassNotFoundException e) {
            throw new IllegalStateException(
                    "无法通知 Executor 清理缓存: " + executorAddress, e);
        }
    }

    @SuppressWarnings("unchecked")
    private <T> RemoteTaskResult<T> sendTask(
            String executorAddress, Task<T> task, int attemptId) {
        HostPort hostPort = HostPort.parse(executorAddress);

        try (Socket socket = new Socket()) {
            socket.connect(
                    new InetSocketAddress(hostPort.host(), hostPort.port()),
                    CONNECT_TIMEOUT_MILLIS);
            socket.setSoTimeout(READ_TIMEOUT_MILLIS);
            try (ObjectOutputStream out = new ObjectOutputStream(
                    new BufferedOutputStream(socket.getOutputStream()))) {
                out.flush();
                ObjectInputStream in = new ObjectInputStream(
                        new BufferedInputStream(socket.getInputStream()));
                out.writeObject(new RemoteTaskRequest<>(task, attemptId));
                out.flush();

                return (RemoteTaskResult<T>) in.readObject();
            }
        } catch (IOException | ClassNotFoundException e) {
            throw new IllegalStateException("网络通信失败: " + executorAddress, e);
        }
    }

    private String executorFor(Task<?> task, int taskIndex, int attemptId) {
        int startIndex = taskIndex % executorAddresses.size();
        for (String location : task.preferredLocations()) {
            if (executorAddresses.contains(location)) {
                startIndex = executorAddresses.indexOf(location);
                break;
            }
        }
        return executorAddresses.get(
                (startIndex + attemptId) % executorAddresses.size());
    }

    private record HostPort(String host, int port) {

        static HostPort parse(String address) {
            int colon = address.lastIndexOf(':');
            if (colon <= 0 || colon == address.length() - 1) {
                throw new IllegalArgumentException(
                        "executor address must be host:port: " + address);
            }
            return new HostPort(
                    address.substring(0, colon),
                    Integer.parseInt(address.substring(colon + 1)));
        }
    }
}

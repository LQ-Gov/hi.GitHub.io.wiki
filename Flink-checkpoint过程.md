checkpoint过程

1.checkpoint的创建是在构建ExecutionGraph时创建的，也就是在Builder中

`DefaultExecutionGraphBuilder#buildGraph`代码如下

```JAVA
// configure the state checkpointing
if (isDynamicGraph) {
    // dynamic graph does not support checkpointing so we skip it
    log.warn("Skip setting up checkpointing for a job with dynamic graph.");
//这里首先判断是否需要开启checkPoint,也就是看checPointSetting是否为null
} else if (isCheckpointingEnabled(jobGraph)) {
    JobCheckpointingSettings snapshotSettings = jobGraph.getCheckpointingSettings();

    //...忽略代码
    
    //最终这里执行开启了checkpointCoordinator
    executionGraph.enableCheckpointing(
            chkConfig,
            hooks,
            checkpointIdCounter,
            completedCheckpointStore,
            rootBackend,
            rootStorage,
            checkpointStatsTrackerFactory.get(),
            checkpointsCleaner,
            jobManagerConfig.getString(STATE_CHANGE_LOG_STORAGE));
}

```

```JAVA
public void enableCheckpointing(
            CheckpointCoordinatorConfiguration chkConfig,
            List<MasterTriggerRestoreHook<?>> masterHooks,
            CheckpointIDCounter checkpointIDCounter,
            CompletedCheckpointStore checkpointStore,
            StateBackend checkpointStateBackend,
            CheckpointStorage checkpointStorage,
            CheckpointStatsTracker statsTracker,
            CheckpointsCleaner checkpointsCleaner,
            String changelogStorageName) {

    //...省略代码
    
    // create the coordinator that triggers and commits checkpoints and holds the state
    checkpointCoordinator =
            new CheckpointCoordinator(
                    jobInformation.getJobId(),
                    chkConfig,
                    operatorCoordinators,
                    checkpointIDCounter,
                    checkpointStore,
                    checkpointStorage,
                    ioExecutor,
                    checkpointsCleaner,
                    new ScheduledExecutorServiceAdapter(checkpointCoordinatorTimer),
                    failureManager,
                    createCheckpointPlanCalculator(
                            chkConfig.isEnableCheckpointsAfterTasksFinish()),
                    new ExecutionAttemptMappingProvider(getAllExecutionVertices()),
                    checkpointStatsTracker);


    if (checkpointCoordinator.isPeriodicCheckpointingConfigured()) {
        // the periodic checkpoint scheduler is activated and deactivated as a result of
        // job status changes (running -> on, all other states -> off)
        //这里相注册了一个Job状态的监听器，当Job状态为JobStatus.RUNNING,则start，否则stop,对应的执行方法分别为
        //startCheckpointScheduler和stopCheckpointScheduler
        registerJobStatusListener(checkpointCoordinator.createActivatorDeactivator());
    }

    ...
}
```

`startCheckpointScheduler`中调用了`scheduleTriggerWithDelay`周期性执行`ScheduledTrigger#run`->`triggerCheckpoint`

```JAVA
public CompletableFuture<CompletedCheckpoint> triggerCheckpoint(
        CheckpointProperties props,
        @Nullable String externalSavepointLocation,
        boolean isPeriodic) {

    CheckpointTriggerRequest request =
            new CheckpointTriggerRequest(props, externalSavepointLocation, isPeriodic);
    //这里对整个JOB的checkpoint状态做了检查，检查是否超过了最大请求数，
    //检查当前正在处理的checkpoint是否超过设置的最大并发checkpoint数量，
    //检查checkpoint的间隔是否达到设置的两次checkpoint的时间间隔，如果都没问题则调用startTriggeringCheckpoint
    chooseRequestToExecute(request).ifPresent(this::startTriggeringCheckpoint);
    return request.onCompletionPromise;
}
```

接下来依次为
1.`CheckpointCoordinator#startTriggeringCheckpoint`
2.`DefaultCheckpointPlanCalculator#calculateCheckpointPlan``于检查task是否都处于运行状态 3.`CheckpointCoordinator#createPendingCheckpoint\`\`\`

`createPendingCheckpoint`中注册了一个定时器`CheckpointCanceller`，用于checkpoint超时后的取消

4.`CheckpointCoordinator#triggerCheckpointRequest`
5.`CheckpointCoordinator#triggerTasks`

```java
private CompletableFuture<Void> triggerTasks(
        CheckpointTriggerRequest request, long timestamp, PendingCheckpoint checkpoint) {
   

    ...
    //这里依次将checkpoint通知下发
    for (Execution execution : checkpoint.getCheckpointPlan().getTasksToTrigger()) {
        if (request.props.isSynchronous()) {
            acks.add(
                    execution.triggerSynchronousSavepoint(
                            checkpointId, timestamp, checkpointOptions));
        } else {
            acks.add(execution.triggerCheckpoint(checkpointId, timestamp, checkpointOptions));
        }
    }
    return FutureUtils.waitForAll(acks);
}
```

6.`Execution#triggerSynchronousSavepoint`
7.`Execution#triggerCheckpointHelper`
8.`TaskManagerGateway#triggerCheckpoint`
9.`TaskExecutor#triggerCheckpoint` 这里就已经通过RPC调用来到了TM端
10.`Task#triggerCheckpointBarrier`
11.`CheckpointableTask#triggerCheckpointAsync`

`CheckpointableTask` 是个接口,它的实现类有很多，但主要是分为source,operator,sink 三部分

12.`SourceOperatorStreamTask#triggerCheckpointNowAsync`
13.`SourceOperatorStreamTask#triggerCheckpointAsync`
14.`StreamTask#triggerCheckpointAsyncInMailbox`
15.`StreamTask#performCheckpoint`这里是checkpoint的核心逻辑

16.`SubtaskCheckpointCoordinator#checkpointState`实现类为`SubtaskCheckpointCoordinatorImpl`

```java
public void checkpointState(
        CheckpointMetaData metadata,
        CheckpointOptions options,
        CheckpointMetricsBuilder metrics,
        OperatorChain<?, ?> operatorChain,
        boolean isTaskFinished,
        Supplier<Boolean> isRunning)
        throws Exception {

    checkNotNull(options);
    checkNotNull(metrics);

    // All of the following steps happen as an atomic step from the perspective of barriers and
    // records/watermarks/timers/callbacks.
    // We generally try to emit the checkpoint barrier as soon as possible to not affect
    // downstream
    // checkpoint alignments
    //如果当前checkpointId<task的上一次checkpointid,则认为当前checkpint操作无效，则取消
    if (lastCheckpointId >= metadata.getCheckpointId()) {
        LOG.info(
                "Out of order checkpoint barrier (aborted previously?): {} >= {}",
                lastCheckpointId,
                metadata.getCheckpointId());
        channelStateWriter.abort(metadata.getCheckpointId(), new CancellationException(), true);
        checkAndClearAbortedStatus(metadata.getCheckpointId());
        return;
    }
    //如果本次的checkpint准备时间过长(也就是该方法之前的逻辑)，则会给出一个warnning log
    logCheckpointProcessingDelay(metadata);

    // Step (0): Record the last triggered checkpointId and abort the sync phase of checkpoint
    // if necessary.
    lastCheckpointId = metadata.getCheckpointId();
    if (checkAndClearAbortedStatus(metadata.getCheckpointId())) {
        // broadcast cancel checkpoint marker to avoid downstream back-pressure due to
        // checkpoint barrier align.
        operatorChain.broadcastEvent(new CancelCheckpointMarker(metadata.getCheckpointId()));
        LOG.info(
                "Checkpoint {} has been notified as aborted, would not trigger any checkpoint.",
                metadata.getCheckpointId());
        return;
    }

    // if checkpoint has been previously unaligned, but was forced to be aligned (pointwise
    // connection), revert it here so that it can jump over output data
    if (options.getAlignment() == CheckpointOptions.AlignmentType.FORCED_ALIGNED) {
        options = options.withUnalignedSupported();
        initInputsCheckpoint(metadata.getCheckpointId(), options);
    }

    // Step (1): Prepare the checkpoint, allow operators to do some pre-barrier work.
    //           The pre-barrier work should be nothing or minimal in the common case.
    //最终会调用AbstractStreamOperator#prepareSnapshotPreBarrier,默认什么都没做
    operatorChain.prepareSnapshotPreBarrier(metadata.getCheckpointId());

    // Step (2): Send the checkpoint barrier downstream
    LOG.debug(
            "Task {} broadcastEvent at {}, triggerTime {}, passed time {}",
            taskName,
            System.currentTimeMillis(),
            metadata.getTimestamp(),
            System.currentTimeMillis() - metadata.getTimestamp());
    //生成barrier，并往下游广播
    //其核心实现就是在task的输出ResultPartition里，给下游//的每个通道channel都发送一个CheckpointBarrier，下游有//多少个任务，那就会有多少个通道，给每个任务都会发送一//个CheckpointBarrier，这个过程叫做广播。
    CheckpointBarrier checkpointBarrier =
            new CheckpointBarrier(metadata.getCheckpointId(), metadata.getTimestamp(), options);
    operatorChain.broadcastEvent(checkpointBarrier, options.isUnalignedCheckpoint());

    // Step (3): Register alignment timer to timeout aligned barrier to unaligned barrier
    //barrier对齐时间的超时注册
    registerAlignmentTimer(metadata.getCheckpointId(), operatorChain, checkpointBarrier);

    // Step (4): Prepare to spill the in-flight buffers for input and output
    if (options.needsChannelState()) {
        // output data already written while broadcasting event
        channelStateWriter.finishOutput(metadata.getCheckpointId());
    }

    // Step (5): Take the state snapshot. This should be largely asynchronous, to not impact
    // progress of the
    // streaming topology

    Map<OperatorID, OperatorSnapshotFutures> snapshotFutures =
            new HashMap<>(operatorChain.getNumberOfOperators());
    //异步的开始进行快照，不阻塞正常的数据流
    //takeSnapshotSync中逻辑为,对task中的每个operator都各自创建一个future,
    //首先判断operator是否实现了CheckpointedFunction,如果是，则执行其中的snapshotState
    //然后并对其中的每种state，例如OperatorState,KeyedState,KeyedStateManaged，进行快照处理，但这些实际并不会在taskSnapshotSync方法里执行，而是封装成callable,放到finishAndReportAsync中由另外一个线程执行
    //takeSnapshotSync的内部逻辑，依次为
    //1.OperatorChain#snapshotState
    //2.遍历所有的operators依次调用RegularOperatorChain#buildOperatorSnapshotFutures
    //3.遍历所有的operators依次调用RegularOperatorChain#checkpointStreamOperator
    //4.StreamOperator#snapshotState
    //5.StreamOperatorStateHandler#snapshotState以及它的重载snapshotState方法
    //6.CheckpointedStreamOperator#snapshotState,如果CheckpointedStreamOperator的实现类为AbstractUdfStreamOperator(source使用了该类),则执行CheckpointedFunction的判断和其中的snapshotState
    //7.StreamOperatorStateHandler#snapshotState做了对各种state的处理
    try {
        if (takeSnapshotSync(
                snapshotFutures, metadata, metrics, options, operatorChain, isRunning)) {
            finishAndReportAsync(
                    snapshotFutures,
                    metadata,
                    metrics,
                    operatorChain.isTaskDeployedAsFinished(),
                    isTaskFinished,
                    isRunning);
        } else {
            cleanup(snapshotFutures, metadata, metrics, new Exception("Checkpoint declined"));
        }
    } catch (Exception ex) {
        cleanup(snapshotFutures, metadata, metrics, ex);
        throw ex;
    }
}
```

接下来就是checkpoint的report过程

在上面的`finishAndReportAsync`的`AsyncCheckpointRunnable#reportCompletedSnapshotStates`中
1.`TaskStateManagerImpl#reportTaskStateSnapshots`
2.`RpcCheckpointResponder#acknowledgeCheckpoint`
3.接下来就通过RPC调用了JM的`JobMaster#acknowledgeCheckpoint`
4.`SchedulerBase#acknowledgeCheckpoint`
5.`ExecutionGraphHandler#acknowledgeCheckpoint`
6.`CheckpointCoordinator#receiveAcknowledgeMessage`
7.`CheckpointCoordinator#completePendingCheckpoint`
8.`PendingCheckpoint#finalizeCheckpoint` 该方法会生成CompletedCheckpoint并返回,将PendingCheckpoint 转成CompletedCheckpoint，标志着checkpoint过程完成，CompletedCheckpoint里包含了checkpoint的元数据信息，包括checkpoint的路径地址，状态数据大小等等，同时也会将元数据信息进行持久化，目录为`$checkpointDir/$`uuid/chk-\*\*\*/\_metadata，也会把过期的checkpoint数据给删除

9.最终会回到`CheckpointCoordinator#completePendingCheckpoint`方法中,调用`cleanupAfterCompletedCheckpoint`进行notifyCheckpointOnComplete操作

10.`CheckpointCoordinator#sendAcknowledgeMessages`
11.`Execution#notifyCheckpointOnComplete`
12.`TaskManagerGateway#notifyCheckpointOnComplete`
13.`TaskExecutorGateway#confirmCheckpoint`
14.`TaskExcutor#TaskExecutorGateway` 在TM中执行
15.`Task#notifyCheckpointComplete`
16.`Task#notifyCheckpoint`
17.`CheckpointableTask#notifyCheckpointCompleteAsync`
18.`StreamTask#notifyCheckpointComplete`
19.`SubtaskCheckpointCoordinatorImpl#notifyCheckpointComplete`
20.`OperatorChain#notifyCheckpointComplete`
21.`StreamOperatorWrapper#notifyCheckpointComplete`
22.`StreamOperatorStateHandler#notifyCheckpointComplete` 这里判断是否继承`CheckpointListener`,并调用其notifyCheckpointComplete



`CheckpointListener`还有一个方法是`notifyCheckpointAborted`,它的触发流程和notifyCheckpointComplete基本一致，只是触发时机不同，`notifyCheckpointAborted` 会在
1.**checkpoint超时时,由CheckpointCoordinator触发(详见CheckpointCanceller)**
2.**task上报时发生异常，详见`CheckpointCoordinator#finalizeCheckpoint`的catch (Exception e1)部分**
3.**`CheckpointCoordinator`触发各个sourcetask的checkpoint失败的时候,详见`CheckpointCoordinator#triggerCheckpointRequest`中的`onTriggerFailure`和`exceptionally`**
4.**```CheckpointCoordinator#startTriggeringCheckpoint```中的各种```onTriggerFailure``**


各种的state的分配:
RoundRobinOperatorStateRepartitioner#repartitionState

这里就完成了checkpoint的整个过程

kafka的checkpoint核心点:
flink常被人提起的就是EXCALY_ONCE,而这个机制的实现最为经典的是kafka,
这个机制的实现也是基于checkpoint,下面分开来看source和sink端的实现原理
FlinkKafkaShuffleConsumer:
首先看initializeState方法
```java
public final void initializeState(FunctionInitializationContext context) throws Exception {

    OperatorStateStore stateStore = context.getOperatorStateStore();
    //初始化了一个unionListState,用于存储各partition的offset
    this.unionOffsetStates =
            stateStore.getUnionListState(
                    new ListStateDescriptor<>(
                            OFFSETS_STATE_NAME,
                            createStateSerializer(getRuntimeContext().getExecutionConfig())));

    //如果是从上一个snapshot restore的，还会创建一个restoredState,就是宕机恢复的状态
    if (context.isRestored()) {
        restoredState = new TreeMap<>(new KafkaTopicPartition.Comparator());

        // populate actual holder for restored state
        for (Tuple2<KafkaTopicPartition, Long> kafkaOffset : unionOffsetStates.get()) {
            restoredState.put(kafkaOffset.f0, kafkaOffset.f1);
        }

        LOG.info(
                "Consumer subtask {} restored state: {}.",
                getRuntimeContext().getIndexOfThisSubtask(),
                restoredState);
    } else {
        LOG.info(
                "Consumer subtask {} has no restore state.",
                getRuntimeContext().getIndexOfThisSubtask());
    }
}
```
接下来是```FlinkKafkaConsumerBase#open```方法,open方法的代码很多，这里截取了比较重要的逻辑

```JAVA
public void open(Configuration configuration) throws Exception {
        // determine the offset commit mode
        // 不commit,checkpoint时commit,定时commit
        this.offsetCommitMode =
                OffsetCommitModes.fromConfiguration(
                        getIsAutoCommitEnabled(),
                        enableCommitOnCheckpoints,
                        ((StreamingRuntimeContext) getRuntimeContext()).isCheckpointingEnabled());

        // create the partition discoverer
        //...省略
        subscribedPartitionsToStartOffsets = new HashMap<>();
        //这里的allPartitions实际不是all,而是经过partition和subTaskIndex 做hash后过滤后的partition,也是当前subTask负责消费的partition
        final List<KafkaTopicPartition> allPartitions = partitionDiscoverer.discoverPartitions();
        if (restoredState != null) {
            for (KafkaTopicPartition partition : allPartitions) {
                if (!restoredState.containsKey(partition)) {
                    restoredState.put(partition, KafkaTopicPartitionStateSentinel.EARLIEST_OFFSET);
                }
            }

            for (Map.Entry<KafkaTopicPartition, Long> restoredStateEntry :
                    restoredState.entrySet()) {
                // seed the partition discoverer with the union state while filtering out
                // restored partitions that should not be subscribed by this subtask
                //把partition给和subTaskIndex做hash，以给每个subtask分配partition,如果task并行度>partition数量，则会存在部分subtask不工作,然后记录下分配后partition的offset
                if (KafkaTopicPartitionAssigner.assign(
                                restoredStateEntry.getKey(),
                                getRuntimeContext().getNumberOfParallelSubtasks())
                        == getRuntimeContext().getIndexOfThisSubtask()) {
                    subscribedPartitionsToStartOffsets.put(
                            restoredStateEntry.getKey(), restoredStateEntry.getValue());
                }
            }

            //...省略代码
        } else {
            
            // use the partition discoverer to fetch the initial seed partitions,
            // and set their initial offsets depending on the startup mode.
            // for SPECIFIC_OFFSETS and TIMESTAMP modes, we set the specific offsets now;
            // for other modes (EARLIEST, LATEST, and GROUP_OFFSETS), the offset is lazily
            // determined
            // when the partition is actually read.
            //这里一段是指定了起始offset后，对offset的调整,省略
            switch (startupMode) {
                //...省略
            }
    }
```

然后是正式消费kafka,```FlinkKafkaConsumerBase#run```，这个方法里核心点就是```createFetcher```和AbstractFetcher#runFetchLoop```

其中```createFetcher```中创建了一个```KafkaConsumerThread```,并在其run方法中创建kafka consumer，并assign其对应的partition,然后开始消费，并将消费结果写入到```KafkaConsumerThread.handover```对象中


```AbstractFetcher#runFetchLoop```中启动```KafkaConsumerThread```线程，然后通过```handover.pollNext()```获取数据

```JAVA
public void runFetchLoop() throws Exception {
    try {
        // kick off the actual Kafka consumer
        //启动消费线程
        consumerThread.start();

        while (running) {
            // this blocks until we get the next records
            // it automatically re-throws exceptions encountered in the consumer thread
            //消费线程把数据写入handover,这里进行消费
            final ConsumerRecords<byte[], byte[]> records = handover.pollNext();

            // get the records for each topic partition
            for (KafkaTopicPartitionState<T, TopicPartition> partition :
                    subscribedPartitionStates()) {

                List<ConsumerRecord<byte[], byte[]>> partitionRecords =
                        records.records(partition.getKafkaPartitionHandle());
                //该方法在KafkaShuffleFetcher中有重载，会在这个方法中通过KafkaTopicPartitionState记录各个partition的的offset
                partitionConsumerRecordsHandler(partitionRecords, partition);
            }
        }
    } finally {
        // this signals the consumer thread that no more work is to be done
        consumerThread.shutdown();
    }

    // on a clean exit, wait for the runner thread
    try {
        consumerThread.join();
    } catch (InterruptedException e) {
        // may be the result of a wake-up interruption after an exception.
        // we ignore this here and only restore the interruption state
        Thread.currentThread().interrupt();
    }
}
```
接下来snapshotState
```JAVA
public final void snapshotState(FunctionSnapshotContext context) throws Exception {
    if (!running) {
        LOG.debug("snapshotState() called on closed source");
    } else {
        unionOffsetStates.clear();

        final AbstractFetcher<?, ?> fetcher = this.kafkaFetcher;
        if (fetcher == null) {
            // the fetcher has not yet been initialized, which means we need to return the
            // originally restored offsets or the assigned partitions
            for (Map.Entry<KafkaTopicPartition, Long> subscribedPartition :
                    subscribedPartitionsToStartOffsets.entrySet()) {
                unionOffsetStates.add(
                        Tuple2.of(
                                subscribedPartition.getKey(), subscribedPartition.getValue()));
            }

            if (offsetCommitMode == OffsetCommitMode.ON_CHECKPOINTS) {
                // the map cannot be asynchronously updated, because only one checkpoint call
                // can happen
                // on this function at a time: either snapshotState() or
                // notifyCheckpointComplete()
                pendingOffsetsToCommit.put(context.getCheckpointId(), restoredState);
            }
        } else {
        //核心逻辑，获取各个partition的offset，存储到unionOffsetStates中去
            HashMap<KafkaTopicPartition, Long> currentOffsets = fetcher.snapshotCurrentState();

            if (offsetCommitMode == OffsetCommitMode.ON_CHECKPOINTS) {
                // the map cannot be asynchronously updated, because only one checkpoint call
                // can happen
                // on this function at a time: either snapshotState() or
                // notifyCheckpointComplete()
                pendingOffsetsToCommit.put(context.getCheckpointId(), currentOffsets);
            }

            for (Map.Entry<KafkaTopicPartition, Long> kafkaTopicPartitionLongEntry :
                    currentOffsets.entrySet()) {
                unionOffsetStates.add(
                        Tuple2.of(
                                kafkaTopicPartitionLongEntry.getKey(),
                                kafkaTopicPartitionLongEntry.getValue()));
            }
        }

        if (offsetCommitMode == OffsetCommitMode.ON_CHECKPOINTS) {
            // truncate the map of pending offsets to commit, to prevent infinite growth
            while (pendingOffsetsToCommit.size() > MAX_NUM_PENDING_CHECKPOINTS) {
                pendingOffsetsToCommit.remove(0);
            }
        }
    }
}
```
最后就是在notifyCheckpointComplete阶段，调用```fetcher.commitInternalOffsetsToKafka```真正的把offset回写到了kafka



FlinkKafkaShuffleProducer:
sink的EXACLY_ONCE相对source，要复杂一些,flink给出了一个TwoPhaseCommitSinkFunction接口,将数据分为几个状态
1.事务已创建 2.事务预提交 3.事务预commit 4.事务commit

这个接口的执行顺序为
0.recoverAndAbort(在initializeState阶段,abort所有没有达到状态3的事务)
1.beginTransaction 开启新事务
2.invoke
3.preCommit
4.commit

依旧是先看`FlinkKafkaProducer#initializeState`方法
```java
public void initializeState(FunctionInitializationContext context) throws Exception {
   //...省略代码
    
    nextTransactionalIdHintState =
            context.getOperatorStateStore()
                    .getUnionListState(NEXT_TRANSACTIONAL_ID_HINT_DESCRIPTOR_V2);

    if (context.getOperatorStateStore()
            .getRegisteredStateNames()
            .contains(NEXT_TRANSACTIONAL_ID_HINT_DESCRIPTOR)) {
        migrateNextTransactionalIdHindState(context);
    }

    String actualTransactionalIdPrefix;
    if (this.transactionalIdPrefix != null) {
        actualTransactionalIdPrefix = this.transactionalIdPrefix;
    } else {
        String taskName = getRuntimeContext().getTaskName();
        // Kafka transactional IDs are limited in length to be less than the max value of
        // a short, so we truncate here if necessary to a more reasonable length string.
        if (taskName.length() > maxTaskNameSize) {
            taskName = taskName.substring(0, maxTaskNameSize);
            LOG.warn(
                    "Truncated task name for Kafka TransactionalId from {} to {}.",
                    getRuntimeContext().getTaskName(),
                    taskName);
        }
        actualTransactionalIdPrefix =
                taskName
                        + "-"
                        + ((StreamingRuntimeContext) getRuntimeContext()).getOperatorUniqueID();
    }
    transactionalIdsGenerator =
            new TransactionalIdsGenerator(
                    actualTransactionalIdPrefix,
                    getRuntimeContext().getIndexOfThisSubtask(),
                    getRuntimeContext().getNumberOfParallelSubtasks(),
                    kafkaProducersPoolSize,
                    SAFE_SCALE_DOWN_FACTOR);

    if (semantic != FlinkKafkaProducer.Semantic.EXACTLY_ONCE) {
        nextTransactionalIdHint = null;
    } else {
        ArrayList<FlinkKafkaProducer.NextTransactionalIdHint> transactionalIdHints =
                Lists.newArrayList(nextTransactionalIdHintState.get());
        if (transactionalIdHints.size() > 1) {
            throw new IllegalStateException(
                    "There should be at most one next transactional id hint written by the first subtask");
        } else if (transactionalIdHints.size() == 0) {
            nextTransactionalIdHint = new FlinkKafkaProducer.NextTransactionalIdHint(0, 0);

            // this means that this is either:
            // (1) the first execution of this application
            // (2) previous execution has failed before first checkpoint completed
            //
            // in case of (2) we have to abort all previous transactions
            //(1) execution第一次运行
            //(2) 上一次checkpoint失败,这时需要abort之前所有的事务
            abortTransactions(transactionalIdsGenerator.generateIdsToAbort());
        } else {
            nextTransactionalIdHint = transactionalIdHints.get(0);
        }
    }
    //调用个TwoPhaseCommitSinkFunction的initializeState
    super.initializeState(context);
}
```

接下来看`TwoPhaseCommitSinkFunction#initializeState`

```java
public void initializeState(FunctionInitializationContext context) throws Exception {
  

    state = context.getOperatorStateStore().getListState(stateDescriptor);

    boolean recoveredUserContext = false;
    if (context.isRestored()) {
        LOG.info("{} - restoring state", name());
        for (State<TXN, CONTEXT> operatorState : state.get()) {
            userContext = operatorState.getContext();
            //继续提交所有的PendingCommit状态的事务
            List<TransactionHolder<TXN>> recoveredTransactions =
                    operatorState.getPendingCommitTransactions();
            List<TXN> handledTransactions = new ArrayList<>(recoveredTransactions.size() + 1);
            for (TransactionHolder<TXN> recoveredTransaction : recoveredTransactions) {
                // If this fails to succeed eventually, there is actually data loss
                recoverAndCommitInternal(recoveredTransaction);
                handledTransactions.add(recoveredTransaction.handle);
                LOG.info("{} committed recovered transaction {}", name(), recoveredTransaction);
            }

            {
                if (operatorState.getPendingTransaction() != null) {
                //abort未进入pendingCommit状态的事务
                    TXN transaction = operatorState.getPendingTransaction().handle;
                    recoverAndAbort(transaction);
                    handledTransactions.add(transaction);
                    LOG.info(
                            "{} aborted recovered transaction {}",
                            name(),
                            operatorState.getPendingTransaction());
                }
            }

            if (userContext.isPresent()) {
                finishRecoveringContext(handledTransactions);
                recoveredUserContext = true;
            }
        }
    }

    // if in restore we didn't get any userContext or we are initializing from scratch
    if (!recoveredUserContext) {
        LOG.info("{} - no state to restore", name());

        userContext = initializeUserContext();
    }
    this.pendingCommitTransactions.clear();
    //调用beginTransaction创建一个新事务
    currentTransactionHolder = beginTransactionInternal();
    LOG.debug("{} - started new transaction '{}'", name(), currentTransactionHolder);
}
```
```FlinkKafkaProducer#open```方法比较简单，没什么太重要的逻辑，略

```FlinkKafkaShuffleProducer#invoke(KafkaTransactionState transaction, IN next, Context context)```方法,将数据进行send，但不会flush


```TwoPhaseCommitSinkFunction#snapshotState```如下，该阶段进入了preCommit,而```FlinkKafkaProducer#preCommit```,调用了producer.flush,将数据发送至kafka server端,但不会提交事务

```java
  @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        // this is like the pre-commit of a 2-phase-commit transaction
        // we are ready to commit and remember the transaction

        long checkpointId = context.getCheckpointId();
        LOG.debug(
                "{} - checkpoint {} triggered, flushing transaction '{}'",
                name(),
                context.getCheckpointId(),
                currentTransactionHolder);
        //如果上一个事务还未完成，则使其进入preCommit状态，此时调用了preCommit方法
        if (currentTransactionHolder != null) {
            preCommit(currentTransactionHolder.handle);
            pendingCommitTransactions.put(checkpointId, currentTransactionHolder);
            LOG.debug("{} - stored pending transactions {}", name(), pendingCommitTransactions);
        }

        // no need to start new transactions after sink function is closed (no more input data)
        //开启一个新事务
        if (!finished) {
            currentTransactionHolder = beginTransactionInternal();
        } else {
            currentTransactionHolder = null;
        }
        LOG.debug("{} - started new transaction '{}'", name(), currentTransactionHolder);

        state.clear();
        //将信息写入state，然后暂存
        state.add(
                new State<>(
                        this.currentTransactionHolder,
                        new ArrayList<>(pendingCommitTransactions.values()),
                        userContext));
    }
```

最后是在```notifyCheckpointComplete```调用了commit方法，```FlinkKafkaProducer#commit```的实现对事务进行了commitTransaction


总结一下，flink的exacly_once,在source和operator中是通过对state的保存和恢复来达成，而在sink端，需要外部存储的配合,一般来说需要支持事务，如果无法支持事务，也需要支持幂等性，形成伪exacly_once
参考资料:
[Flink源码分析——Checkpoint源码分析(一)](https://zhuanlan.zhihu.com/p/392556253)

[Flink Job重启/Task恢复策略简介](https://blog.csdn.net/hellojoy/article/details/103629637)  
[Flink大规模作业调度性能优化](https://developer.aliyun.com/article/857415)

下面就开始介绍flink的任务调度

在此之前,需要先说个概念,slot

在flink run命令中有一个```--slot```参数,表示是每个container包含多少个slot(槽)

其实这个概念有点抽象,它只是一个逻辑上的划分，严格的说它并和任何物理资源相对应（例如CPU核或者线程),它能起到的作用仅仅作为一个对一个container上能运行的最大task数量的限制,但在flink架构中，我们把它作为分配资源的最小单位

而在flink内部,slot概念又衍生出shardSlot,PhysicalSlot和LogicalSlot

其中**PhysicalSlot**对应的就是我们上面说的```--slot```，它表示taskexecutor中一个实际的slot

**shardSlot**:在flink中，为了减少数据的传输，会把多个task合并成一个task,并共享一个slot,也就是SlotSharingGroup,shardSlot实际是PhysicalSlot的概念的转换，它和PhysicalSlot是一一对应的,但它更偏向于突出slot共享的概念

**LogicalSlot**:这个概念对应的是task和slot之间的一种映射，由于SlotSharingGroup的原因，多个task会共享同一个shardSlot,但对于上层来说还是一个task对应一个slot,那么这里的这个slot就是指的LogicalSlot了


接下来就正式介绍flink的任务调度机制了，入口是**JobMaster#startScheduling**  

经过
1.**JobMaster#startScheduling**   
2.**SchedulerBase#startScheduling**  
3.**DefaultScheduler#startSchedulingInternal**  
4.**PipelinedRegionSchedulingStrategy#startScheduling**在流式模式下，使用的PipelinedRegionSchedulingStrategy  
5.**PipelinedRegionSchedulingStrategy#maybeScheduleRegions**接下来就是以region为单位进行调度  
6、**PipelinedRegionSchedulingStrategy#maybeScheduleRegion**  
7.**DefaultScheduler#allocateSlotsAndDeploy**  
8.**DefaultScheduler#allocateSlots**  
9.**SlotSharingExecutionSlotAllocator#allocateSlotsFor**  

```java
public List<SlotExecutionVertexAssignment> allocateSlotsFor(
        List<ExecutionVertexID> executionVertexIds) {

    SharedSlotProfileRetriever sharedSlotProfileRetriever =
            sharedSlotProfileRetrieverFactory.createFromBulk(new HashSet<>(executionVertexIds));
    //对excutionVertex进行分组，因为每个task会由多个并行度，这里就是划分哪些task是可以合并为一个group的,例如source1，source2,map1,map2,就会划分为group1:(source1,map1),group2:(source2,map2)
    Map<ExecutionSlotSharingGroup, List<ExecutionVertexID>> executionsByGroup =
            executionVertexIds.stream()
                    .collect(
                            Collectors.groupingBy(
                                    slotSharingStrategy::getExecutionSlotSharingGroup));
    //对每个group分配一个shardSlot,这里的getOrAllocateSharedSlot下面会简单说一下
    Map<ExecutionSlotSharingGroup, SharedSlot> slots =
            executionsByGroup.keySet().stream()
                    .map(group -> getOrAllocateSharedSlot(group, sharedSlotProfileRetriever))
                    .collect(
                            Collectors.toMap(
                                    SharedSlot::getExecutionSlotSharingGroup,
                                    Function.identity()));
    //分配logicalSlot,这里面对shardSlot(physicalSlot)进行了关联绑定,多个logicalSlot会对应一个shardSlot
    Map<ExecutionVertexID, SlotExecutionVertexAssignment> assignments =
            allocateLogicalSlotsFromSharedSlots(slots, executionsByGroup);

    // we need to pass the slots map to the createBulk method instead of using the allocator's
    // 'sharedSlots'
    // because if any physical slots have already failed, their shared slots have been removed
    // from the allocator's 'sharedSlots' by failed logical slots.
    //这里的bulk操作是对请求physicalSlot的状态的一些监听，不是主要逻辑
    SharingPhysicalSlotRequestBulk bulk = createBulk(slots, executionsByGroup);
    bulkChecker.schedulePendingRequestBulkTimeoutCheck(bulk, allocationTimeout);

    return executionVertexIds.stream().map(assignments::get).collect(Collectors.toList());
}
```

```java
private SharedSlot getOrAllocateSharedSlot(
        ExecutionSlotSharingGroup executionSlotSharingGroup,
        SharedSlotProfileRetriever sharedSlotProfileRetriever) {
    //这里可以看出来,sharedSlots缓存了一个以executionSlotSharingGroup为key的map,如果key不存在，则会区申请一个新的PhysicalSlot,而此时也并不是立刻就申请到，而是返回一个future,然后异步等待PhysicalSlot的申请结果
    return sharedSlots.computeIfAbsent(
            executionSlotSharingGroup,
            group -> {
                SlotRequestId physicalSlotRequestId = new SlotRequestId();
                ResourceProfile physicalSlotResourceProfile =
                        getPhysicalSlotResourceProfile(group);
                SlotProfile slotProfile =
                        sharedSlotProfileRetriever.getSlotProfile(
                                group, physicalSlotResourceProfile);
                PhysicalSlotRequest physicalSlotRequest =
                        new PhysicalSlotRequest(
                                physicalSlotRequestId,
                                slotProfile,
                                slotWillBeOccupiedIndefinitely);
                CompletableFuture<PhysicalSlot> physicalSlotFuture =
                        slotProvider
                                .allocatePhysicalSlot(physicalSlotRequest)
                                .thenApply(PhysicalSlotRequest.Result::getPhysicalSlot);
                return new SharedSlot(
                        physicalSlotRequestId,
                        physicalSlotResourceProfile,
                        group,
                        physicalSlotFuture,
                        slotWillBeOccupiedIndefinitely,
                        this::releaseSharedSlot);
            });
}
```

返回到上面第7步的**DefaultScheduler#allocateSlotsAndDeploy**，接下来就是

10.**DefaultScheduler#waitForAllSlotsAndDeploy**  
11.**DefaultScheduler#deployAll**  

```java
private BiFunction<Void, Throwable, Void> deployAll(
        final List<DeploymentHandle> deploymentHandles) {
    return (ignored, throwable) -> {
        propagateIfNonNull(throwable);
        for (final DeploymentHandle deploymentHandle : deploymentHandles) {
            final SlotExecutionVertexAssignment slotExecutionVertexAssignment =
                    deploymentHandle.getSlotExecutionVertexAssignment();
            final CompletableFuture<LogicalSlot> slotAssigned =
                    slotExecutionVertexAssignment.getLogicalSlotFuture();
            checkState(slotAssigned.isDone());
            //这里可以看到是每个LogicalSlot一次进行部署了，当然这一操作也是异步的,是基于的complateFuture.handle方法
            FutureUtils.assertNoException(
                    slotAssigned.handle(deployOrHandleError(deploymentHandle)));
        }
        return null;
    };
}
```

12.**DefaultScheduler#deployOrHandleError**
13.**DefaultScheduler#deployTaskSafe**
14.**DefaultExecutionVertexOperations#deploy**  
15.**ExecutionVertex#deploy**

到**ExecutionVertex#deploy** 里，就是开始连接对应的taskmanager,接下来调用```taskManagerGateway.submitTask```，这里是一个RPC调用，实际会调用对应的TM上的submitTask,也就是```TaskExecutor#submitTask```


```TaskExecutor#submitTask```中会创建一个Task对象,此时它会调用startTaskThread启动一个线程来运行该task
## flink client的启动流程
入口:`org.apache.flink.client.cli.CliFrontend:main`

1.`CliFrontend`中会创建`StreamContextEnvironment`,然后用户代码中会通过getExecutionEnvironment`来加载
这里就是如果是通过CliFrontend启动的，会创建一个StreamExecutionEnvironment,
而如果是在本地测试的话，由于没有CliFrontend创建StreamExecutionEnvironment则getExecutionEnvironment会创建一个LocalStreamEnvironment

2.addSource,map,flatMap会创建各种Transformation  
**OneInputTransformation**:普通的source的各种map,flatMap算子
**TwoInputTransformation**:connect的各种map,flatMap算子  

然后添加到ExecutionEnvironment的transformations里

3 执行execute, 生成streamGraph  


[Flink 源码之 yarn-session 启动流程,主要是对deployInternal方法的注释比较清晰](https://www.jianshu.com/p/0c5ea35266ef)

## flink集群端的启动流程

flink 集群端的入口为 `ClusterEntrypoint`

![uml图](images/ClusterEntrypoint.png)


根据上图命名可以看出，在standalone模式下，使用的是 `StandaloneSessionClusterEntrypoint`和`StandaloneApplicationClusterEntryPoint`

Yarn模式下使用的 `YarnApplicationClusterEntryPoint` 和 YarnSessionClusterEntrypoint`

其实还有一种是 `YarnJobClusterEntrypoint`，但现在已经被标记为@Deprecated了

这三种对应的分别是 flink的三种任务提交方式:  
**per-job**:`YarnSessionClusterEntrypoint`   (每个job都是独立的JM和TM，job之间相互独立和资源隔离)  
**application**:`YarnApplicationClusterEntryPoint` (和per-job模式类似，知识把任务的提交过程(main方法)放在了集群中)  
**session**:`YarnSessionClusterEntrypoint` (拥有固定的JM和TM,多个任务间共享JM,任务间不独立，如果JM挂掉了，则所有的job都是影响，适合资源紧张的情况)  

本文重点是看 `YarnApplicationClusterEntryPoint`模式


```java
public final class YarnApplicationClusterEntryPoint extends ApplicationClusterEntryPoint {

    ...

    public static void main(final String[] args) {
        // startup checks and logging
        EnvironmentInformation.logEnvironmentInfo(
                LOG, YarnApplicationClusterEntryPoint.class.getSimpleName(), args);
        SignalHandler.register(LOG);
        JvmShutdownSafeguard.installAsShutdownHook(LOG);

        Map<String, String> env = System.getenv();

        final String workingDirectory = env.get(ApplicationConstants.Environment.PWD.key());
        Preconditions.checkArgument(
                workingDirectory != null,
                "Working directory variable (%s) not set",
                ApplicationConstants.Environment.PWD.key());

        try {
            YarnEntrypointUtils.logYarnEnvironmentInformation(env, LOG);
        } catch (IOException e) {
            LOG.warn("Could not log YARN environment information.", e);
        }

        //加载flink相关的配置
        final Configuration dynamicParameters =
                ClusterEntrypointUtils.parseParametersOrExit(
                        args,
                        new DynamicParametersConfigurationParserFactory(),
                        YarnApplicationClusterEntryPoint.class);
        final Configuration configuration =
                YarnEntrypointUtils.loadConfiguration(workingDirectory, dynamicParameters, env);

        PackagedProgram program = null;
        try {
            program = getPackagedProgram(configuration);
        } catch (Exception e) {
            LOG.error("Could not create application program.", e);
            System.exit(1);
        }

        try {
            configureExecution(configuration, program);
        } catch (Exception e) {
            LOG.error("Could not apply application configuration.", e);
            System.exit(1);
        }

        YarnApplicationClusterEntryPoint yarnApplicationClusterEntrypoint =
                new YarnApplicationClusterEntryPoint(configuration, program);
        //执行该entryPoint，实际调用的是clusterEntrypoint.startCluster()
        ClusterEntrypoint.runClusterEntrypoint(yarnApplicationClusterEntrypoint);
    }

    ...
}

```
接下来核心的调用路径如下

1.**ClusterEntrypoint#runCluster**

2.**ClusterEntrypoint#initializeServices**:在这个方法里，初始化了各种服务，包含resourceId,工作目录(workingDirectory),基于akka的通信系统(rpcSystem)线程池(ioExecutor),HA服务(haServices)一般是基于zk，文件传输服务(blobServer)，监控服务等等

3.接下来就进入:**DefaultDispatcherResourceManagerComponentFactory#create**,这里主要是创建了几个核心的服务,如下

3.1 **ResourceManagerService** :这个服务主要提供的是各种资源的申请，后面根据不同的实现对接的是yarn,k8s,或者内存资源

3.2 **LeaderGatewayRetriever\<DispatcherGateway\>**:这个主要是给外部提供一些服务接口，例如submitJob,这里采用的基于akka rpc的通信方式，具体的接口是由DispatcherGateway，内部做了一个动态代理,来使得所有接口调用都会远程调用转发到对应akka actor上

3.2 LeaderGatewayRetriever\<ResourceManagerGateway\>: 同上,这个是操作ResourceManager的

3.3 WebMonitorEndpoint 客户端的所有请求都由该组件接收处理,例如监控UI上的所有信息都是通过这个服务获取到的

3.4 **DispatcherRunner**: 这个是核心的一个服务，等于是将整个集群run了起来，这个地方比较绕，实际上核心的逻辑是在DispatcherLeaderProcessFactory里  
3.4.1 **DispatcherLeaderProcessFactory.create**  
3.4.2 **DispatcherLeaderProcess#start**  
3.4.3 **DispatcherLeaderProcess#onStart**  
3.4.4 onStart里调用**DispatcherGatewayServiceFactory.create**  
3.4.5 **DispatcherFactory.createDispatcher**
3.4.6 创建**Dispatcher**,这里 Per-Job模式用的是MiniDispatcher,Per-Job是MiniDispatcher，Session是StandaloneDispatcher

这里需要额外提一下,flink的RPC机制，flink的通信是基于akka

其中 核心类是RpcEndpoint,关于其实现类的UML图如下

![uml图](images/RpcEndpoint.png)


```JAVA
public class ActiveResourceManager<WorkerType extends ResourceIDRetrievable>
        extends ResourceManager<WorkerType> implements ResourceEventHandler<WorkerType> {
    ...

    public ActiveResourceManager(
            ResourceManagerDriver<WorkerType> resourceManagerDriver,
            Configuration flinkConfig,
            RpcService rpcService,
            UUID leaderSessionId,
            ResourceID resourceId,
            HeartbeatServices heartbeatServices,
            DelegationTokenManager delegationTokenManager,
            SlotManager slotManager,
            ResourceManagerPartitionTrackerFactory clusterPartitionTrackerFactory,
            BlocklistHandler.Factory blocklistHandlerFactory,
            JobLeaderIdService jobLeaderIdService,
            ClusterInformation clusterInformation,
            FatalErrorHandler fatalErrorHandler,
            ResourceManagerMetricGroup resourceManagerMetricGroup,
            ThresholdMeter startWorkerFailureRater,
            Duration retryInterval,
            Duration workerRegistrationTimeout,
            Duration previousWorkerRecoverTimeout,
            Executor ioExecutor) {
        super(
                rpcService,
                leaderSessionId,
                resourceId,
                heartbeatServices,
                delegationTokenManager,
                slotManager,
                clusterPartitionTrackerFactory,
                blocklistHandlerFactory,
                jobLeaderIdService,
                clusterInformation,
                fatalErrorHandler,
                resourceManagerMetricGroup,
                Time.fromDuration(
                        Preconditions.checkNotNull(flinkConfig)
                                .get(AkkaOptions.ASK_TIMEOUT_DURATION)),
                ioExecutor);

    }
    ...
}
```
这里拿ActiveResourceManager举例,第一个参数是传入一个RpcService,这个其实就是前面创建的akka service

```java
public abstract class RpcEndpoint implements RpcGateway, AutoCloseableAsync {


    protected RpcEndpoint(final RpcService rpcService, final String endpointId) {
        this.rpcService = checkNotNull(rpcService, "rpcService");
        this.endpointId = checkNotNull(endpointId, "endpointId");

        //这里是重点
        this.rpcServer = rpcService.startServer(this);
        this.resourceRegistry = new CloseableRegistry();

        this.mainThreadExecutor =
                new MainThreadExecutor(rpcServer, this::validateRunsInMainThread, endpointId);
        registerResource(this.mainThreadExecutor);
    }
```
一步步跟进super()构造函数,到RpcEnpoint这里，会看到```this.rpcServer = rpcService.startServer(this);```这里开始创建akka的actor,并创建基于当前RpcEndpoint(也就是this对象)的动态代理,如下

```JAVA
@Override
    public <C extends RpcEndpoint & RpcGateway> RpcServer startServer(C rpcEndpoint) {
        checkNotNull(rpcEndpoint, "rpc endpoint");

        //具体创建actor的代码 在这个registerAkkaRpcActor里
        final SupervisorActor.ActorRegistration actorRegistration =
                registerAkkaRpcActor(rpcEndpoint);
        final ActorRef actorRef = actorRegistration.getActorRef();
        final CompletableFuture<Void> actorTerminationFuture =
                actorRegistration.getTerminationFuture();

        LOG.info(
                "Starting RPC endpoint for {} at {} .",
                rpcEndpoint.getClass().getName(),
                actorRef.path());

        final String akkaAddress = AkkaUtils.getAkkaURL(actorSystem, actorRef);
        final String hostname;
        Option<String> host = actorRef.path().address().host();
        if (host.isEmpty()) {
            hostname = "localhost";
        } else {
            hostname = host.get();
        }

        Set<Class<?>> implementedRpcGateways =
                new HashSet<>(RpcUtils.extractImplementedRpcGateways(rpcEndpoint.getClass()));

        implementedRpcGateways.add(RpcServer.class);
        implementedRpcGateways.add(AkkaBasedEndpoint.class);

        final InvocationHandler akkaInvocationHandler;
        ///这里的rpcEndpoint即我们要创建的RpcEndpoint,创建AkkaInvocationHandler，并基于此类创建动态代理
        if (rpcEndpoint instanceof FencedRpcEndpoint) {
            // a FencedRpcEndpoint needs a FencedAkkaInvocationHandler
            akkaInvocationHandler =
                    new FencedAkkaInvocationHandler<>(
                            akkaAddress,
                            hostname,
                            actorRef,
                            configuration.getTimeout(),
                            configuration.getMaximumFramesize(),
                            configuration.isForceRpcInvocationSerialization(),
                            actorTerminationFuture,
                            ((FencedRpcEndpoint<?>) rpcEndpoint)::getFencingToken,
                            captureAskCallstacks,
                            flinkClassLoader);
        } else {
            /
            akkaInvocationHandler =
                    new AkkaInvocationHandler(
                            akkaAddress,
                            hostname,
                            actorRef,
                            configuration.getTimeout(),
                            configuration.getMaximumFramesize(),
                            configuration.isForceRpcInvocationSerialization(),
                            actorTerminationFuture,
                            captureAskCallstacks,
                            flinkClassLoader);
        }

        // Rather than using the System ClassLoader directly, we derive the ClassLoader
        // from this class . That works better in cases where Flink runs embedded and all Flink
        // code is loaded dynamically (for example from an OSGI bundle) through a custom ClassLoader
        ClassLoader classLoader = getClass().getClassLoader();

        @SuppressWarnings("unchecked")
        RpcServer server =
                (RpcServer)
                        Proxy.newProxyInstance(
                                classLoader,
                                implementedRpcGateways.toArray(
                                        new Class<?>[implementedRpcGateways.size()]),
                                akkaInvocationHandler);

        return server;
    }
```
这里创建actor的链路比较长，就不多介绍，反正最终就相当于实现了一个server，这个server提供的具体方法就是该RpcEndpoint中的所有函数，所有对该server的本地/远程调用都映射到具体RpcEndpoint实现类的具体方法上,更细节的代码可以深入registerAkkaRpcActor方法，查看actor的创建过程


回到上面的**DispatcherRunner**的创建,这里会执行dispatcher.start(),然后调用onStart方法

```JAVA
@Override
public void onStart() throws Exception {
    try {
        startDispatcherServices();
    } catch (Throwable t) {
        final DispatcherException exception =
                new DispatcherException(
                        String.format("Could not start the Dispatcher %s", getAddress()), t);
        onFatalError(exception);
        throw exception;
    }

    startCleanupRetries();
    //这里开始资源的申请和任务的调度
    startRecoveredJobs();

    this.dispatcherBootstrap =
            this.dispatcherBootstrapFactory.create(
                    getSelfGateway(DispatcherGateway.class),
                    this.getRpcService().getScheduledExecutor(),
                    this::onFatalError);
}
```
接下来经过**Dispatcher#startRecoveredJobs**,再经过**Dispatcher#runRecoveredJob**,开始启动JobManagerRunner

1.**JobMasterServiceLeadershipRunner#start**  
2.**JobMasterServiceLeadershipRunner#grantLeadership**
3.**JobMasterServiceLeadershipRunner#startJobMasterServiceProcessAsync**  
4.**JobMasterServiceLeadershipRunner#verifyJobSchedulingStatusAndCreateJobMasterServiceProcess**  
5.**JobMasterServiceLeadershipRunner#createNewJobMasterServiceProcess**  
6.**DefaultJobMasterServiceProcessFactory#create**  
7.**new DefaultJobMasterServiceProcess**  这里在DefaultJobMasterServiceProcess的构造函数中执行了```jobMasterServiceFactory.createJobMasterService```，最终创建了一个JobMaster  
8.接下来经过**JobMaster#start**->**JobMaster#OnStart**就开始执行**JobMaster#startJobExecution**

```JAVA
private void startJobExecution() throws Exception {
    validateRunsInMainThread();

    JobShuffleContext context = new JobShuffleContextImpl(jobGraph.getJobID(), this);
    shuffleMaster.registerJob(context);
    //资源的申请
    startJobMasterServices();

    log.info(
            "Starting execution of job '{}' ({}) under job master id {}.",
            jobGraph.getName(),
            jobGraph.getJobID(),
            getFencingToken());
    //任务的调度
    startScheduling();
}
```

```JAVA
private void startJobMasterServices() throws Exception {
    try {
        this.taskManagerHeartbeatManager = createTaskManagerHeartbeatManager(heartbeatServices);
        this.resourceManagerHeartbeatManager =
                createResourceManagerHeartbeatManager(heartbeatServices);

        // start the slot pool make sure the slot pool now accepts messages for this leader
        //主要是启动两个定时任务，一个是对空闲slot的检查，一个是批量检查slot的申请状态
        slotPoolService.start(getFencingToken(), getAddress(), getMainThreadExecutor());

        // job is ready to go, try to establish connection with resource manager
        //   - activate leader retrieval for the resource manager
        //   - on notification of the leader, the connection will be established and
        //     the slot pool will start requesting slots
        //这里主要的业务逻辑在ResourceManagerLeaderListener中,执行逻辑大体如下
        //1.JobMaster#notifyLeaderAddress
        //2.JobMaster#notifyOfNewResourceManagerLeader
        //3.JobMaster#reconnectToResourceManager
        //4.JobMaster#tryConnectToResourceManager
        //5.JobMaster#connectToResourceManager
        //6. 在connectToResourceManager方法里，就创建了ResourceManagerConnection，并调用其start方法
        resourceManagerLeaderRetriever.start(new ResourceManagerLeaderListener());
    } catch (Exception e) {
        handleStartJobMasterServicesError(e);
    }
}
```

```JAVA
//这是ResourceManagerConnection
public void start() {
    checkState(!closed, "The RPC connection is already closed");
    checkState(
            !isConnected() && pendingRegistration == null,
            "The RPC connection is already started");

    //createNewRegistration是最重要的方法，registration的创建和，启动后的逻辑都在里面，后者是通过future的whenCompleteAsync方式进行回调的,这里调用的是new JobMaster.ResourceManagerConnection 并通过rpcService.connect创建了一个ResourceManagerGateway.class的代理对象
    final RetryingRegistration<F, G, S, R> newRegistration = createNewRegistration();

    if (REGISTRATION_UPDATER.compareAndSet(this, null, newRegistration)) {
        //start只是对registration的启动，可以不细看,里面对registration的future调用了complate
        newRegistration.startRegistration();
    } else {
        // concurrent start operation
        newRegistration.cancel();
    }
}
```
```JAVA
private RetryingRegistration<F, G, S, R> createNewRegistration() {
        RetryingRegistration<F, G, S, R> newRegistration = checkNotNull(generateRegistration());

        CompletableFuture<RetryingRegistration.RetryingRegistrationResult<G, S, R>> future =
                newRegistration.getFuture();

        future.whenCompleteAsync(
                (RetryingRegistration.RetryingRegistrationResult<G, S, R> result,
                        Throwable failure) -> {
                    if (failure != null) {
                        if (failure instanceof CancellationException) {
                            // we ignore cancellation exceptions because they originate from
                            // cancelling
                            // the RetryingRegistration
                            log.debug(
                                    "Retrying registration towards {} was cancelled.",
                                    targetAddress);
                        } else {
                            // this future should only ever fail if there is a bug, not if the
                            // registration is declined
                            onRegistrationFailure(failure);
                        }
                    } else {
                        if (result.isSuccess()) {
                            targetGateway = result.getGateway();
                            //当Registration.start之后，执行的是这个地方,并最终调用了
                            //JobMaster#establishResourceManagerConnection
                            onRegistrationSuccess(result.getSuccess());
                        } else if (result.isRejection()) {
                            onRegistrationRejection(result.getRejection());
                        } else {
                            throw new IllegalArgumentException(
                                    String.format(
                                            "Unknown retrying registration response: %s.", result));
                        }
                    }
                },
                executor);

        return newRegistration;
    }
```
```JobMaster#establishResourceManagerConnection```的调用逻辑大体如下，这里真是开启了资源的申请，调用yarn接口创建container,并启动taskExecutor等等

```JAVA
//slotPoolService的connectToResourceManager
public void connectToResourceManager(ResourceManagerGateway resourceManagerGateway) {
    assertHasBeenStarted();
    //这里传入的这个回调函数很重要，实际它是DeclareResourceRequirementServiceConnectionManager.DeclareResourceRequirementsService的实现类，下面的declareResourceRequirements 最终会调用这个回调函数来申请资源
    resourceRequirementServiceConnectionManager.connect(
            resourceRequirements ->
                    resourceManagerGateway.declareRequiredResources(
                            jobMasterId, resourceRequirements, rpcTimeout));

    declareResourceRequirements(declarativeSlotPool.getResourceRequirements());
}
```

当开始申请资源时，```resourceManagerGateway.declareRequiredResources```的调用逻辑主要 如下
1.**DeclarativeSlotManager#processResourceRequirements** 这个里面先调用```resourceTracker.notifyResourceRequirements```来注册每个Job需要多少资源，然后```checkResourceRequirementsWithDelay```来申请资源
2.**DeclarativeSlotManager#checkResourceRequirementsWithDelay**
3.**DeclarativeSlotManager#checkResourceRequirements**  

```JAVA
private void checkResourceRequirements() {
    //获取所有Job所需的资源，注意这里是所有的job，如果是在session模式下，这里会存在多个job
    final Map<JobID, Collection<ResourceRequirement>> missingResources =
            resourceTracker.getMissingResources();
    if (missingResources.isEmpty()) {
        return;
    }
    //对
    final Map<JobID, ResourceCounter> unfulfilledRequirements = new LinkedHashMap<>();
    for (Map.Entry<JobID, Collection<ResourceRequirement>> resourceRequirements :
            missingResources.entrySet()) {
        final JobID jobId = resourceRequirements.getKey();
        //这里首先是检查有多少空闲的slot,优先分配，并返回分配之后额外还需要多少资源
        final ResourceCounter unfulfilledJobRequirements =
                tryAllocateSlotsForJob(jobId, resourceRequirements.getValue());
        if (!unfulfilledJobRequirements.isEmpty()) {
            unfulfilledRequirements.put(jobId, unfulfilledJobRequirements);
        }
    }
    //如果没有额外的资源需要，则直接返回
    if (unfulfilledRequirements.isEmpty()) {
        return;
    }

    ResourceCounter pendingSlots =
            ResourceCounter.withResources(
                    taskExecutorManager.getPendingTaskManagerSlots().stream()
                            .collect(
                                    Collectors.groupingBy(
                                            PendingTaskManagerSlot::getResourceProfile,
                                            Collectors.summingInt(x -> 1))));
    
    for (Map.Entry<JobID, ResourceCounter> unfulfilledRequirement :
            unfulfilledRequirements.entrySet()) {
        //由于当前slot资源无法满足需求，所以需要申请新的worker，这里就会调用yarn/k8s的接口进行资源申请
        //1.tryFulfillRequirementsWithPendingSlots
        //2.tryAllocateWorkerAndReserveSlot
        //3.taskExecutorManager.allocateWorker
        //4.resourceActions.allocateResource
        //5.ResourceManager#startNewWorker,yarn模式下是ActiveResourceManager#startNewWorker
        //6.yarn模式下是ActiveResourceManager#startNewWorker
        //7.YarnResourceManagerDriver#requestResource 这个方法里就开始调用yarn的接口
        pendingSlots =
                tryFulfillRequirementsWithPendingSlots(
                        unfulfilledRequirement.getKey(),
                        unfulfilledRequirement.getValue().getResourcesWithCount(),
                        pendingSlots);
    }
}
```

这里专门介绍下YarnResourceManagerDriver
```JAVA
//
@Override
protected void initializeInternal() throws Exception {
    //这里是比较重要的一点，在初始化的时候会创建一个YarnContainerEventHandler，这是一个回调类，在申请完container后会触发其中对应的的方法
    final YarnContainerEventHandler yarnContainerEventHandler = new YarnContainerEventHandler();
    try {
        resourceManagerClient =
                yarnResourceManagerClientFactory.createResourceManagerClient(
                        yarnHeartbeatIntervalMillis, yarnContainerEventHandler);
        resourceManagerClient.init(yarnConfig);
        resourceManagerClient.start();

        final RegisterApplicationMasterResponse registerApplicationMasterResponse =
                registerApplicationMaster();
        getContainersFromPreviousAttempts(registerApplicationMasterResponse);
        taskExecutorProcessSpecContainerResourcePriorityAdapter =
                new TaskExecutorProcessSpecContainerResourcePriorityAdapter(
                        registerApplicationMasterResponse.getMaximumResourceCapability(),
                        ExternalResourceUtils.getExternalResourceConfigurationKeys(
                                flinkConfig,
                                YarnConfigOptions.EXTERNAL_RESOURCE_YARN_CONFIG_KEY_SUFFIX));
    } catch (Exception e) {
        throw new ResourceManagerException("Could not start resource manager client.", e);
    }

    nodeManagerClient =
            yarnNodeManagerClientFactory.createNodeManagerClient(yarnContainerEventHandler);
    nodeManagerClient.init(yarnConfig);
    nodeManagerClient.start();
}
```

```JAVA
@Override
public CompletableFuture<YarnWorkerNode> requestResource(
        TaskExecutorProcessSpec taskExecutorProcessSpec) {
    checkInitialized();
    ...

    if (!priorityAndResourceOpt.isPresent()) {
        requestResourceFuture.completeExceptionally(
                new ResourceManagerException(
                        String.format(
                                "Could not compute the container Resource from the given TaskExecutorProcessSpec %s. "
                                        + "This usually indicates the requested resource is larger than Yarn's max container resource limit.",
                                taskExecutorProcessSpec)));
    } else {
        final Priority priority = priorityAndResourceOpt.get().getPriority();
        final Resource resource = priorityAndResourceOpt.get().getResource();
        //这里开始申请container
        addContainerRequest(resource, priority);

        // make sure we transmit the request fast and receive fast news of granted allocations
        resourceManagerClient.setHeartbeatInterval(containerRequestHeartbeatIntervalMillis);

        ...
    }

    return requestResourceFuture;
}
```

```YarnContainerEventHandler```回调函数如下
```java
class YarnContainerEventHandler
        implements AMRMClientAsync.CallbackHandler, NMClientAsync.CallbackHandler {

    @Override
    public void onContainersCompleted(List<ContainerStatus> statuses) {
        ...
    }

    @Override
    public void onContainersAllocated(List<Container> containers) {
        runAsyncWithFatalHandler(
                () -> {
                    checkInitialized();
                    log.info("Received {} containers.", containers.size());

                    for (Map.Entry<Priority, List<Container>> entry :
                            groupContainerByPriority(containers).entrySet()) {
                        //在该函数内部，启动了yarn container的applicationMaster，这里对应的类是YarnTaskExecutorRunner
                        onContainersOfPriorityAllocated(entry.getKey(), entry.getValue());
                    }

                    // if we are waiting for no further containers, we can go to the
                    // regular heartbeat interval
                    if (getNumRequestedNotAllocatedWorkers() <= 0) {
                        resourceManagerClient.setHeartbeatInterval(yarnHeartbeatIntervalMillis);
                    }
                });
    }
    ...

}
```
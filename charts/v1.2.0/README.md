# Koord-queue
Koord-queue用于管理Kubernetes中的AI/ML和批处理工作负载。它允许系统管理员为队列定制作业队列管理，以在不同队列之间提供灵活性和公平性。结合配额系统（类似于Kubernetes资源配额），Koord-queue自动化并优化工作负载和资源配额管理，以最大限度地提高集群资源利用率。

## 架构
![image.png](https://raw.githubusercontent.com/koord-queue/koord-queue/main/doc/img/architecture-updated.jpg)

## 关键功能
- 基于工作负载优先级、创建时间和配额的作业队列
- 支持队列中作业优先级的动态调整
- 在队列之间提供公平性

## Kubeflow 训练任务

安装对应的 Kubeflow Training Operator v1 CRD 后，可分别通过 `extension.tf.enable`、`extension.pytorch.enable` 和 `extension.mpi.enable` 启用 TFJob、PyTorchJob 和 MPIJob，默认均关闭。
提交任务时将 `spec.runPolicy.suspend` 设为 `true`。使用 ElasticQuota 时，还需在任务的 `metadata.labels` 中设置 `quota.scheduling.koordinator.sh/name`，值为目标 ElasticQuota 的名称。调度器按该标签选择同名队列。
控制器会将 `spec.runPolicy.schedulingPolicy.queue` 复制到 QueueUnit 的 `koord-queue/queue-name` 注解。任务上显式设置的同名注解优先，配额归属仍由标签决定。

## Release Note

| 产品版本 | 发布日期 | 变更内容 |
| --- | --- | --- |
| Koord-Queue v1.9.0 | 待发布 | 新增 QueueUnit Conditions、启动超时退避和 Kubeflow 原生暂停与恢复。支持 RayJob 按需扩容，修复配额释放后优先级队列未及时重试的问题。 |
| [Koord-Queue v1.8.0](https://github.com/koordinator-sh/koord-queue/releases/tag/v1.8.0) | 2026年4月27日 | 修复 ElasticQuota 插件问题，改进构建、测试和发布流程。 |

### Koord-Queue v1.9.0 主要变更

- **启动超时**时，控制器会请求暂停已获配额且包含 PodSet 的任务。等任务回到排队状态且原有工作负载 Pod 停止后，控制器释放配额。退避期结束后，任务才能重新申请配额。`status.backoffReason` 区分启动超时（`StartupTimeout`）和准入检查失败（`AdmissionCheckFailed`）。
- **Kubeflow 训练任务**支持通过 `spec.runPolicy.suspend` 暂停和恢复，控制器会保留用户主动设置的暂停状态。计算 MPIJob 资源请求时会计入 Launcher 的初始化容器。
- 开启 `--manage-all-jobs` 后，控制器可接管已运行的 **RayJob v1 和 Argo Workflow**。RayJob 创建的 RayCluster 不会重复排队。RayJob 首次申请资源时会考虑 Worker 组的 `minReplicas`，运行中扩容失败时保留已有配额。
- **Priority 队列**会在运行中或已结束的任务释放配额后重新检查等待中的任务。控制器重启时，已结束的 QueueUnit 不再占用配额。

升级时请先更新 QueueUnit CRD，再升级控制器，以保留 `status.backoffReason`。目前已验证与 Koordinator v1.8.0 的兼容性，与 Koordinator v1.9.0 的兼容性仍待验证。

### Koord-Queue v1.9.0 Feature Gates

`featureGates` 会同时传递给 `koord-queue` 和 `koord-queue-controllers`。以下实验性能力默认关闭。

- `QueueUnitActive` 控制 QueueUnit 暂停和恢复。
- `QueueUnitRequeueState` 在控制器重启后保留指数退避状态，依赖 `QueueUnitConditions`。
- `MaximumExecutionTime` 限制任务的最长执行时间，依赖 `QueueUnitActive` 和 `QueueUnitConditions`。

通过 `extension.jobextensions.config` 为 Job、TFJob 和 PyTorchJob 配置启动超时（`runningTimeout`）和退避时间（`backoffTimeout`）。如果只有部分副本运行，达到 `partialRunningTimeout` 后只释放未运行副本的配额。启动超时和部分副本超时默认均关闭。Pod 回收需单独启用 `extension.jobextensions.enablePodReclaim`。

## kube-queue 历史版本

| 产品版本 | 发布日期 | 变更内容 |
| --- | --- | --- |
| kube-queue v0.1.0 | 2022年10月15日 | kube-queue 应用上线 |
| kube-queue v0.1.1 | 2023年1月10日 | kube-queue 多队列版本上线 |
| kube-queue v0.1.2 | 2023年1月12日 | 修复 kube-queue 偶尔长时间无法出队的Bug |
| kube-queue v0.1.3 | 2023年1月12日 | 修复 kube-queue 偶尔丢失QueueUnit的Bug |
| kube-queue v0.1.4 | 2023年2月14日 | 修复 kube-queue 偶尔QueueUnit出队后Used信息丢失的Bug |
| kube-queue v0.1.5 | 2023年2月28日 | 修复 kube-queue 偶尔删除任务失败的Bug |
| kube-queue v0.1.6 | 2023年3月15日 | 修复TFJOB不显示State的Bug |
| kube-queue v0.1.8 | 2023年4月25日 | 增加严格优先级出队功能 |
| kube-queue v0.1.9 | 2023年5月16日 | 增加长时间Pending任务重新入队功能以及多队列公平调度 |
| kube-queue v0.1.10 | 2023年6月14日 | `kube-queue-controller`、`tf-operator-extension` 和 `pytorch-operator-extension` 支持 ARM 架构 |
| kube-queue v0.1.11 | 2023年6月30日 | 任务更新时同步更新Queueunit状态 |
| kube-queue v0.1.12 | 2023年7月20日 | kube-queue 支持在队列级别配置队列阻塞功能开关，支持通过将extension中的timeout参数配置成0来关闭重新入队功能 |
| kube-queue v0.1.13 | 2023年7月26日 | 修复更新时缺少LastUpdateTime可能导致组件无法工作的问题 |
| kube-queue v0.2.0 | 2023年8月29日 | 支持通过 Arena 提交的 MPI Job 和 Argo Workflow 排队。优化出队失败日志。支持在 ElasticQuotaTree 中使用 `kube-queue/max-jobs` 限制同时出队的 Job 数量。 |
| kube-queue v0.2.1 | 2023年8月31日 | 修复Template中的NodeSelector导致在Worker节点上无法调度的问题 |
| kube-queue v0.2.2 | 2023年9月4日 | 新增对Kubernetes原生Job类型的支持 |
| kube-queue v0.3.0 | 2023年9月13日 | 新增对在Queue中透出任务排队序列信息 |
| kube-queue v0.3.1 | 2023年9月13日 | 修复删除QueueUnit时偶尔导致队列错误的问题 |
| kube-queue v0.3.3 | 2023年12月26日 | 通过环境变量设置全局阻塞队列时将会全局刷新所有Queue的阻塞队列模式 |
| kube-queue v0.3.4 | 2024年1月4日 | 修复Block模式下删除队头任务时偶尔导致队头阻塞的问题 |
| kube-queue v0.4.0 | 2024年2月1日 | 支持SparkApplication排队，需要与ACK应用市场中的Spark-Operator同时使用 |
| kube-queue v1.21.1 | 2024年6月18日 | Queue 支持配置 AdmissionCheck。默认安装 ProvReq AdmissionCheck Controller。Job Extensions 在 QueueUnit 中传递 PodSet。 |
| kube-queue v1.21.2 | 2024年7月16日 | 修复 Helm Chart 模板中 Resource 渲染错误的问题。 |
| kube-queue v1.22.2 | 2025年7月24日 | 支持与调度器配合进行任务扩缩和重启，新增 `waiting-for-pods-ready` 特性。 |

### ProReq Admission Check Controller
| 版本号 | 变更时间      | 变更内容                                                                      |
|-----|-----------|---------------------------------------------------------------------------|
|v1.0.0-aliyun-3e867557   | 2024年6月27日 | 支持ProReq Admission Check，支持通过--enable-reservation=true与资源预留结合 |

### Job Extensions Release Note
| 版本号 | 变更时间      | 变更内容                                                                      |
|-----|-----------|---------------------------------------------------------------------------|
| v0.4.0-aliyun-64d96075   | 2024年2月1日 | 同时支持PytorchJob、TfJob、MPIJob、BatchJob以及SparkApplication，通过Deployment启动参数控制 |
|v0.4.1-aliyun-4aa6611c| 2024年2月2日 | 支持超时重新入队功能，修复tfjob出队问题                                                    |
|v0.4.6-aliyun-0f09a156| 2024年6月18日 | 支持在QueueUnits中传递PodSet                                                    |

### Pytorch Operator Extension Release Note
| 版本号 | 变更时间        | 变更内容           |
| ------ |-------------|-------------------|
| v1 |  | 1. 支持通过Arena提交的Pytorch Job的入队排队 |
| v1.7.1 | 2023年8月29日 | 1. 支持感知Scheduled状态，Job可以通过此状态表示一个任务的Pod已有Nodename；2. Job排队时将给Job新增Queuing状态 |
| v1.7.2 | 2023年9月4日 | 新增在QueueUnit中传递Job的Label和Annotation信息 |
| v1.7.3 | 2023年10月13日 | QueueUnit出队后将Queuing状态设置为False |

### Tf Operator Extension Release Note
| 版本号 | 变更时间        | 变更内容           |
| ------ |-------------|-------------------|
| v1 |  | 1. 支持通过Arena提交的Tf Job的入队排队 |
| v1.7.1 | 2023年8月29日 | 1. 支持感知Scheduled状态，Job可以通过此状态表示一个任务的Pod已有Nodename；2. Job排队时将给Job新增Queuing状态 |
| v1.7.2 | 2023年9月4日 | 新增在QueueUnit中传递Job的Label和Annotation信息 |
| v1.7.3 | 2023年10月13日 | QueueUnit出队后将Queuing状态设置为False |

### MPI Operator Extension Release Note
| 版本号 | 变更时间        | 变更内容           |
| ------ |-------------|-------------------|
| v0.0.1 | 2023年8月29日 | 1. 支持通过Arena提交的MPI Job的入队排队，默认不开启，可通过将extension.mpi.enable置为true的方式启用 |
| v0.1.0 | 2023年9月4日 | 新增在QueueUnit中传递Job的Label和Annotation信息 |

### Argo Operator Extension Release Note
| 版本号 | 变更时间        | 变更内容           |
| ------ |-------------|-------------------|
| v0.1.0 | 2023年8月29日 | 1. 支持Argo Workflow以整体进行任务排队，可通过将extension.argo.enable置为true的方式启用 |
| v0.1.1 | 2023年9月4日 | 新增在QueueUnit中传递Job的Label和Annotation信息 |

### Batch Job Operator Extension Release Note
| 版本号 | 变更时间        | 变更内容           |
| ------ |-------------|-------------------|
| v0.1.0 | 2023年8月29日 | 1. 支持以Kubernetes原生Job类型进行任务排队，可通过将extension.batchjob.enable置为true的方式启用 |
| v0.1.1 | 2023年10月8日 | 1. 新增通过--qps以及--burst设置组件的客户端qps；2. 新增在Job未达到终态时对Job每30s进行一次同步 |

#include "rpcprovider.h"

#include "rpcapplication.h"
#include "rpccontroller.h"
#include "rpcmetrics.h"
#include "zookeeperutil.h"

#include <mymuduo/Logger.h>
#include <mymuduo/TimerId.h>

#include <zstd.h>

#include <algorithm>
#include <chrono>
#include <cerrno>
#include <climits>
#include <cmath>
#include <cstdlib>
#include <cstdio>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <utility>

// 单帧从开始等待到收齐（或丢弃干净）的最长时限；同帧内收到数据不重置
static const double kRpcFrameReceiveTimeoutSec = 30.0;

struct RpcActiveCall
{
    std::shared_ptr<MprpcController> controller; // 本次活动调用的控制器
    // 0=活动，1=已请求取消，2=已完成，CAS 决定取消与完成的先后
    std::atomic<int> state{0};
};

// 连接级准入状态，跨线程共享字段使用原子变量；仅在实现内部可见
struct RpcConnStats
{
    std::atomic<int> inflight{0};         // 当前连接正在处理的请求数
    std::atomic<size_t> inflightBytes{0}; // 当前连接已预留的请求体字节数
    std::atomic<bool> overloaded{false};  // 是否因输出背压暂时拒绝新请求
    int highWaterHits = 0;                // 当前连接触发的高水位次数，仅所属 EventLoop 线程访问
    std::mutex activeMu;                  // 保护活动请求表
    // 按请求 ID 查找可取消调用，弱引用不延长已完成调用的生命周期
    std::unordered_map<uint64_t, std::weak_ptr<RpcActiveCall>> activeCalls;
};

static int64_t RpcProviderSteadyNowNs()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

template <typename T>
static bool TryReserveAtomic(std::atomic<T> &counter, T amount, T limit)
{
    // 原子比较交换可在多个 IO EventLoop 间预留容量，避免超出上限
    if (amount > limit)
    {
        return false;
    }

    T current = counter.load(std::memory_order_relaxed);
    while (current <= limit - amount)
    {
        if (counter.compare_exchange_weak(current, current + amount,
                                          std::memory_order_acq_rel,
                                          std::memory_order_relaxed))
        {
            return true;
        }
    }
    return false;
}

struct RpcQuotaReservation
{
    std::atomic<int> *globalInflight;
    std::atomic<size_t> *globalBytes;
    std::shared_ptr<RpcConnStats> stats;
    size_t bytes; // 本次请求要预留的字节数
    bool hasGlobalInflight = false;
    bool hasGlobalBytes = false;
    bool hasConnInflight = false;
    bool hasConnBytes = false;

    // 获取过程失败或解析提前返回时，析构自动归还已成功预留的配额
    RpcQuotaReservation(std::atomic<int> *globalInflightCounter,
                        std::atomic<size_t> *globalByteCounter,
                        const std::shared_ptr<RpcConnStats> &connectionStats,
                        size_t accountedBytes)
        : globalInflight(globalInflightCounter),
          globalBytes(globalByteCounter),
          stats(connectionStats),
          bytes(accountedBytes)
    {
    }

    ~RpcQuotaReservation()
    {
        if (hasGlobalInflight)
            globalInflight->fetch_sub(1, std::memory_order_release);
        if (hasGlobalBytes)
            globalBytes->fetch_sub(bytes, std::memory_order_release);
        if (hasConnInflight)
            stats->inflight.fetch_sub(1, std::memory_order_release);
        if (hasConnBytes)
            stats->inflightBytes.fetch_sub(bytes, std::memory_order_release);
    }

    bool acquire(int globalInflightLimit, int connInflightLimit,
                 size_t globalByteLimit, size_t connByteLimit)
    {
        hasGlobalInflight =
            TryReserveAtomic(*globalInflight, 1, globalInflightLimit);
        if (!hasGlobalInflight)
            return false;

        hasGlobalBytes =
            TryReserveAtomic(*globalBytes, bytes, globalByteLimit);
        if (!hasGlobalBytes)
            return false;

        hasConnInflight =
            TryReserveAtomic(stats->inflight, 1, connInflightLimit);
        if (!hasConnInflight)
            return false;

        hasConnBytes =
            TryReserveAtomic(stats->inflightBytes, bytes, connByteLimit);
        return hasConnBytes;
    }

    void transfer()
    {
        hasGlobalInflight = false;
        hasGlobalBytes = false;
        hasConnInflight = false;
        hasConnBytes = false;
    }
};

// 一次业务调用的上下文：由 done 闭包负责回收，只在实现内部可见
struct RpcProvider::RpcContext
{
    TcpConnectionPtr conn;                     // 承载本次 RPC 的客户端连接
    uint64_t reqId = 0;                        // 本次请求的唯一标识
    uint64_t traceId = 0;                      // 本次调用的追踪标识
    std::shared_ptr<RpcConnStats> stats;       // 所属连接的准入统计状态
    std::shared_ptr<RpcActiveCall> activeCall; // 支持协作取消的活动调用状态
    size_t accountedBytes = 0;                 // 按 args_size 和 raw_size 估算的请求体预算

    std::string methodKey;  // 由服务名和方法名组成的指标标签
    // 读齐 4 字节长度前缀的时刻，是延迟统计与 deadline 计算的起点
    int64_t startNs = 0;
    int64_t deadlineNs = 0; // 0 表示无截止时间，非零值使用 steady_clock 纳秒

    std::unique_ptr<google::protobuf::Message> request;  // 反序列化后的请求消息
    std::unique_ptr<google::protobuf::Message> response; // 服务生成的响应消息
    std::shared_ptr<MprpcController> controller;         // 保存调用状态并提供协作取消接口

    bool rejected = false; // 线程池投递失败时抑制 OnResponse 重复发送响应
};

// 每个 IO 线程独立维护连接解析状态和未完成帧的资源预留
struct RpcProviderConnState
{
    RpcFrame frame;
    std::shared_ptr<RpcConnStats> stats;
    std::unique_ptr<RpcQuotaReservation> frameReservation;
    TimerId frameTimer;
    bool frameTimerArmed = false;
    // 仅用于"字节流已无法定界"的场景（帧头非法或半包超时），一旦置位只能断开连接
    bool frameAborted = false;
    // 当前帧已被准入拒绝：按长度丢弃剩余字节，不再做准入判断，也不重复回复 429
    bool frameRejected = false;
    // 还需丢弃多少字节才能对齐到下一帧起始位置
    size_t frameDropRemaining = 0;
};

static std::unordered_map<const TcpConnection *, RpcProviderConnState> &
RpcProviderConnStates()
{
    static thread_local std::unordered_map<const TcpConnection *, RpcProviderConnState> states;
    return states;
}

// 半包或正在丢弃的帧迟迟收不齐时，由定时器兜底关闭连接（此时流已无法定界）
// 同一帧只 arm 一次且收到数据不重置，避免对端用慢速滴灌无限延长等待
static void ArmFrameReceiveTimer(const TcpConnectionPtr &conn,
                                 RpcProviderConnState &connectionState)
{
    if (connectionState.frameTimerArmed)
    {
        return;
    }

    std::weak_ptr<TcpConnection> weakConn = conn;
    connectionState.frameTimerArmed = true;
    connectionState.frameTimer = conn->getLoop()->runAfter(
        kRpcFrameReceiveTimeoutSec, [weakConn]()
        {
            std::shared_ptr<TcpConnection> connection = weakConn.lock();
            if (!connection)
            {
                return;
            }
            auto &states = RpcProviderConnStates();
            auto state = states.find(connection.get());
            if (state == states.end() || state->second.frameAborted)
            {
                return;
            }
            state->second.frameTimerArmed = false;
            state->second.frameRejected = false;
            state->second.frameDropRemaining = 0;
            state->second.frameAborted = true;
            LOG_ERROR("incomplete RPC frame timed out from %s",
                      connection->peerAddress().toIpPort().c_str());
            connection->shutdown();
        });
}

// 帧已完整收齐或被完整丢弃时解除半包定时器，避免旧定时器误关闭正常连接
static void DisarmFrameReceiveTimer(const TcpConnectionPtr &conn,
                                    RpcProviderConnState &connectionState)
{
    if (!connectionState.frameTimerArmed)
    {
        return;
    }
    conn->getLoop()->cancel(connectionState.frameTimer);
    connectionState.frameTimerArmed = false;
}

// 注册到 ZK 的一个节点
struct RpcProviderZkNode
{
    std::string path;
    std::string data;
    bool ephemeral;
};

void RpcProvider::NotifyService(google::protobuf::Service *service)
{
    // 注册服务描述符和方法表，Run() 启动后这些表只读
    if (!service)
    {
        LOG_ERROR("cannot register a null protobuf service");
        return;
    }
    const google::protobuf::ServiceDescriptor *serviceDesc = service->GetDescriptor();

    ServiceInfo info;
    info.name = serviceDesc->full_name();
    info.service = service;

    LOG_INFO("service_name:%s:", info.name.c_str());
    for (int methodIndex = 0; methodIndex < serviceDesc->method_count(); ++methodIndex)
    {
        const google::protobuf::MethodDescriptor *methodDesc =
            serviceDesc->method(methodIndex);
        info.methods.emplace(methodDesc->name(), methodDesc);
        LOG_INFO("method_name:%s:", methodDesc->name().c_str());
    }

    if (!m_serviceMap.emplace(info.name, std::move(info)).second)
    {
        LOG_ERROR("duplicate protobuf service registration: %s", serviceDesc->name().c_str());
    }
}

void RpcProvider::Run()
{
    // 先加载资源限制和线程配置，再启动依赖服务的网络监听
    auto &config = MprpcApplication::GetInstance().GetConfig();

    const std::string ip = config.Load("rpcserverip");
    const std::string portStr = config.Load("rpcserverport");
    if (ip.empty() || portStr.empty())
    {
        LOG_ERROR("rpcserverip/rpcserverport not configured");
        exit(EXIT_FAILURE);
    }
    errno = 0;
    char *portEnd = nullptr;
    const long parsedPort = std::strtol(portStr.c_str(), &portEnd, 10);
    if (errno == ERANGE || portEnd == portStr.c_str() || *portEnd != '\0' ||
        parsedPort < 1 || parsedPort > 65535)
    {
        LOG_ERROR("invalid rpcserverport: %s", portStr.c_str());
        exit(EXIT_FAILURE);
    }
    const uint16_t port = static_cast<uint16_t>(parsedPort);

    m_ioThreads = config.LoadInt("rpcserveriothreads", 4, 1, 256);
    m_maxInflight = config.LoadInt("rpcmaxinflight", 1024, 1, INT_MAX);
    // 全局并发与请求体字节预算；rpcmaxinflight 仍是连接级并发限制
    m_maxGlobalInflight =
        config.LoadInt("rpcmaxglobalinflight", 8192, 1, INT_MAX);
    m_maxGlobalInflightBytes = static_cast<size_t>(
        config.LoadInt("rpcmaxglobalinflightbytes", 512 * 1024 * 1024,
                       1, INT_MAX));
    m_maxConnInflightBytes = static_cast<size_t>(
        config.LoadInt("rpcmaxconninflightbytes", 128 * 1024 * 1024,
                       1, INT_MAX));
    m_highWater = static_cast<size_t>(config.LoadInt("rpchighwater", 8 * 1024 * 1024, 1, INT_MAX));
    m_compress = config.LoadBool("rpccompress", true);
    m_compressLevel = config.LoadInt("rpccompresslevel", 3, ZSTD_minCLevel(), ZSTD_maxCLevel());
    m_compressMin = static_cast<size_t>(config.LoadInt("rpccompressmin", 8 * 1024, 0, INT_MAX));
    m_metricsInterval = config.LoadInt("rpcmetricsinterval", 10, 0, INT_MAX);

    const unsigned hardwareThreadCount = std::thread::hardware_concurrency();
    const int defaultWorkers =
        hardwareThreadCount && hardwareThreadCount <= static_cast<unsigned>(INT_MAX / 2)
            ? static_cast<int>(hardwareThreadCount * 2)
            : 8;
    const int workers = config.LoadInt("rpcworkers", defaultWorkers, 1, 4096);
    const int workerQueue = config.LoadInt("rpcworkerqueue", 4096, 1, INT_MAX);

    m_workers.reset(new RpcThreadPool(static_cast<size_t>(workers),
                                      static_cast<size_t>(workerQueue)));
    m_workers->start();

    InetAddress address(port, ip);
    TcpServer server(&m_eventLoop, address, "RpcProvider");

    server.setConnectionCallback(std::bind(&RpcProvider::OnConnection, this,
                                           std::placeholders::_1));
    server.setMessageCallback(std::bind(&RpcProvider::OnMessage, this,
                                        std::placeholders::_1,
                                        std::placeholders::_2,
                                        std::placeholders::_3));
    server.setThreadNum(m_ioThreads);

    // ---- ZooKeeper 注册（可关闭，关闭后仅直连地址可用）----
    const bool useZk = config.LoadBool("zooenabled", !config.Load("zookeeperip", "").empty());
    if (useZk)
    {
        // 注册内容在启动时一次性算好并按值捕获：会话回调由 ZK 工作线程执行
        // 不再依赖 this，因此 provider 销毁后回调也不会踩野指针
        auto nodes = std::make_shared<std::vector<RpcProviderZkNode>>();
        const std::string endpoint = ip + ":" + portStr;
        for (auto &serviceEntry : m_serviceMap)
        {
            nodes->push_back({"/" + serviceEntry.first, "", false});
            for (auto &methodEntry : serviceEntry.second.methods)
            {
                nodes->push_back({"/" + serviceEntry.first + "/" + methodEntry.first, "", false});
                // 每个实例注册独立的临时子节点：多实例可同时注册、下线自动消失
                nodes->push_back({"/" + serviceEntry.first + "/" + methodEntry.first + "/" + endpoint,
                                  endpoint, true});
            }
        }

        ZkClient &zk = ZkClient::global();
        zk.addSessionCallback(this, [nodes](bool isReconnect)
                              {
            if (isReconnect)
            {
                LOG_INFO("zookeeper session re-established, re-registering ephemeral nodes");
            }
            for (const auto &node : *nodes)
            {
                ZkClient::global().Create(node.path.c_str(),
                                          node.data.empty() ? nullptr : node.data.c_str(),
                                          static_cast<int>(node.data.size()),
                                          node.ephemeral ? ZOO_EPHEMERAL : 0);
            } });

        double zkTimeout = config.LoadDouble("rpczkconnecttimeout", 10.0);
        if (!std::isfinite(zkTimeout) || zkTimeout <= 0.0)
        {
            LOG_ERROR("invalid rpczkconnecttimeout=%.3f, using 10 seconds", zkTimeout);
            zkTimeout = 10.0;
        }
        if (!zk.Start(zkTimeout))
        {
            // 句柄仍在后台重试：ZK 恢复后会话建立会自动补注册
            LOG_ERROR("zookeeper unreachable after %.1fs, provider starts WITHOUT registry "
                      "(discovery clients cannot find it until zookeeper recovers)",
                      zkTimeout);
        }
    }
    else
    {
        LOG_INFO("zooenabled=0 (or zookeeperip empty): provider runs without service registry");
    }

    if (m_metricsInterval > 0)
    {
        m_eventLoop.runEvery(m_metricsInterval, [this]()
                             { DumpMetrics(); });
    }

    LOG_INFO("RpcProvider start service at ip:%s port:%u iothreads=%d workers=%d "
             "maxinflight=%d globalmaxinflight=%d globalbytes=%zu connbytes=%zu compress=%d",
             ip.c_str(), port, m_ioThreads, workers, m_maxInflight,
             m_maxGlobalInflight, m_maxGlobalInflightBytes,
             m_maxConnInflightBytes, m_compress ? 1 : 0);

    server.start();
    m_eventLoop.loop();

    // ---- EventLoop 退出，回收资源 ----
    if (useZk)
    {
        ZkClient::global().removeSessionCallbacks(this);
    }
    if (m_workers)
    {
        m_workers->stop();
    }
}

void RpcProvider::OnConnection(const TcpConnectionPtr &conn)
{
    // 新连接初始化解析状态，关闭时清除线程本地状态
    if (conn->connected())
    {
        RpcProviderConnState &connectionState = RpcProviderConnStates()[conn.get()];
        if (!connectionState.stats)
        {
            connectionState.stats = std::make_shared<RpcConnStats>();
        }
        connectionState.frame.reset();

        // 背压：对端不消费时限制积压，避免 outputBuffer 无限增长
        conn->setHighWaterMarkCallback(
            [this](const TcpConnectionPtr &connection, size_t mark)
            { OnHighWater(connection, mark); },
            m_highWater);
        conn->setWriteCompleteCallback(
            [this](const TcpConnectionPtr &connection)
            { OnWriteComplete(connection); });

        LOG_INFO("new connection: %s", conn->peerAddress().toIpPort().c_str());
    }
    else
    {
        // 连接关闭时通知仍在运行的业务处理协作取消，避免孤儿业务继续工作
        std::vector<std::shared_ptr<RpcActiveCall>> activeCalls;
        auto connectionStateIterator = RpcProviderConnStates().find(conn.get());
        if (connectionStateIterator != RpcProviderConnStates().end() &&
            connectionStateIterator->second.stats)
        {
            std::lock_guard<std::mutex> lock(connectionStateIterator->second.stats->activeMu);
            for (auto &entry : connectionStateIterator->second.stats->activeCalls)
            {
                if (std::shared_ptr<RpcActiveCall> activeCall = entry.second.lock())
                {
                    activeCalls.push_back(std::move(activeCall));
                }
            }
            connectionStateIterator->second.stats->activeCalls.clear();
        }
        for (const auto &activeCall : activeCalls)
        {
            int expected = 0;
            if (activeCall->state.compare_exchange_strong(expected, 1,
                                                          std::memory_order_acq_rel))
            {
                activeCall->controller->StartCancel();
            }
        }
        if (connectionStateIterator != RpcProviderConnStates().end() &&
            connectionStateIterator->second.frameTimerArmed)
        {
            conn->getLoop()->cancel(connectionStateIterator->second.frameTimer);
        }
        RpcProviderConnStates().erase(conn.get());
        LOG_INFO("connection closed: %s", conn->peerAddress().toIpPort().c_str());
    }
}

void RpcProvider::CancelRequest(const std::shared_ptr<RpcConnStats> &stats,
                                uint64_t reqId)
{
    std::shared_ptr<RpcActiveCall> activeCall;
    {
        std::lock_guard<std::mutex> lock(stats->activeMu);
        auto active = stats->activeCalls.find(reqId);
        if (active != stats->activeCalls.end())
        {
            activeCall = active->second.lock();
        }
    }
    if (activeCall)
    {
        // 只有尚未完成的调用能赢得取消竞争，重复/迟到取消会被忽略
        int expected = 0;
        if (activeCall->state.compare_exchange_strong(expected, 1,
                                                      std::memory_order_acq_rel))
        {
            activeCall->controller->StartCancel();
        }
    }
}

void RpcProvider::OnHighWater(const TcpConnectionPtr &conn, size_t mark)
{
    // 输出缓存持续增长时对该连接限流，反复触发则关闭连接
    auto connectionStateIterator = RpcProviderConnStates().find(conn.get());
    if (connectionStateIterator == RpcProviderConnStates().end() ||
        !connectionStateIterator->second.stats)
    {
        return;
    }
    RpcConnStats &connectionStats = *connectionStateIterator->second.stats;
    ++connectionStats.highWaterHits;

    if (connectionStats.highWaterHits >= 2)
    {
        // 输出缓冲再次越过水位：对端未及时读取，断开连接以保护服务端
        LOG_ERROR("peer not draining output buffer (mark=%zu), force close %s",
                  mark, conn->peerAddress().toIpPort().c_str());
        RpcMetrics::instance().record("server", "__backpressure__", 0, false, false, true);
        conn->shutdown();
        return;
    }

    connectionStats.overloaded.store(true, std::memory_order_relaxed);
    LOG_INFO("output buffer hit high water mark %zu, shedding new requests on %s",
             mark, conn->peerAddress().toIpPort().c_str());
}

void RpcProvider::OnWriteComplete(const TcpConnectionPtr &conn)
{
    // 输出缓冲排空：解除背压，重新允许该连接接收新请求
    auto connectionStateIterator = RpcProviderConnStates().find(conn.get());
    if (connectionStateIterator == RpcProviderConnStates().end() ||
        !connectionStateIterator->second.stats)
    {
        return;
    }
    connectionStateIterator->second.stats->highWaterHits = 0;
    connectionStateIterator->second.stats->overloaded.store(false, std::memory_order_relaxed);
}

void RpcProvider::OnMessage(const TcpConnectionPtr &conn,
                            Buffer *buffer,
                            Timestamp time)
{
    // 一次读事件中尽可能消费所有完整帧，尾部不完整数据留待下次继续解析
    (void)time;

    RpcProviderConnState &connectionState = RpcProviderConnStates()[conn.get()];
    if (!connectionState.stats)
        connectionState.stats = std::make_shared<RpcConnStats>();

    if (connectionState.frameAborted)
    {
        buffer->retrieveAll();
        return;
    }

    // 上一批数据里已判定拒绝的帧：只按剩余长度丢字节，把流对齐到下一帧
    // 这里不做准入判断也不再回复 429，从而不影响同一连接上的其他请求
    if (connectionState.frameRejected)
    {
        const size_t droppedNow =
            std::min(buffer->readableBytes(), connectionState.frameDropRemaining);
        buffer->retrieve(droppedNow);
        connectionState.frameDropRemaining -= droppedNow;
        if (connectionState.frameDropRemaining > 0)
        {
            // 还没对齐：等待剩余字节到达，由帧定时器兜底防止连接被长期占用
            ArmFrameReceiveTimer(conn, connectionState);
            return;
        }

        connectionState.frameRejected = false;
        connectionState.frame.reset();
        DisarmFrameReceiveTimer(conn, connectionState);
        // 对齐完成，继续解析同一批数据中后续的完整帧
    }

    for (;;)
    {
        const char *base = buffer->peek();
        const size_t readable = buffer->readableBytes();

        // 保存帧解析进度，避免半包反复解析帧头
        const RpcFrameFeedResult feedResult =
            FeedRpcFrame(base, readable, &connectionState.frame);
        if (feedResult == RpcFrameFeedResult::kError)
        {
            LOG_ERROR("malformed frame from %s (headerSize=%u), closing",
                      conn->peerAddress().toIpPort().c_str(),
                      connectionState.frame.headerSize);
            RpcMetrics::instance().record("server", "__badframe__", 0, false, false, false);
            buffer->retrieveAll();
            connectionState.frame.reset();
            connectionState.frameReservation.reset();
            DisarmFrameReceiveTimer(conn, connectionState);
            conn->shutdown(); // 流已无法定界，只能断开
            return;
        }

        // 准入入口：帧头已解出（kBody）、是本请求帧（非控制帧）、且尚未为本帧预留配额。
        // frameReservation 非空表示已预留，避免同一帧的半包重复扣配额
        if (connectionState.frame.stage == RpcFrame::kBody &&
            connectionState.frame.header.control() == 0 &&
            !connectionState.frameReservation)
        {
            const RpcFrameHeader &header = connectionState.frame.header;
            const size_t rawBodySize = header.raw_size() == 0
                                           ? static_cast<size_t>(header.args_size())
                                           : static_cast<size_t>(header.raw_size());
            const size_t accountedBytes =
                static_cast<size_t>(header.args_size()) + rawBodySize;
            std::unique_ptr<RpcQuotaReservation> reservation(
                new RpcQuotaReservation(&m_globalInflight, &m_globalInflightBytes,
                                        connectionState.stats, accountedBytes));
            if (connectionState.stats->overloaded.load(std::memory_order_relaxed) ||
                !reservation->acquire(m_maxGlobalInflight, m_maxInflight,
                                      m_maxGlobalInflightBytes, m_maxConnInflightBytes))
            {
                RpcMetrics::instance().record("server", "__admission__", 0,
                                              false, false, true);
                // 帧头已解析、args_size 已知，流仍然可以定界：
                // 只回一次 429，然后按帧长度丢弃后续字节，绝不因此断开连接，
                // 否则会把"这一刻容量不够"放大成该连接上所有在途请求失败
                SendError(conn, header.req_id(), header.trace_id(),
                          kRpcFrameServerBusy,
                          "server busy: inflight or request memory limit");

                const size_t totalFrameSize = connectionState.frame.totalSize();
                const size_t droppedNow = std::min(readable, totalFrameSize);
                buffer->retrieve(droppedNow);
                const size_t remainingBytes = totalFrameSize - droppedNow;
                connectionState.frame.reset();

                if (remainingBytes == 0)
                {
                    // 本帧数据已在缓冲区中全部丢弃，本帧结束，解除可能残留的半包定时器
                    DisarmFrameReceiveTimer(conn, connectionState);
                    continue;
                }

                // 半包被拒：先记录丢弃进度，后续读事件里边收边丢
                connectionState.frameRejected = true;
                connectionState.frameDropRemaining = remainingBytes;
                ArmFrameReceiveTimer(conn, connectionState);
                return;
            }
            connectionState.frameReservation = std::move(reservation);
        }

        if (feedResult == RpcFrameFeedResult::kNeedMore)
        {
            if (readable > 0)
            {
                ArmFrameReceiveTimer(conn, connectionState);
            }
            return;
        }

        DisarmFrameReceiveTimer(conn, connectionState);

        const size_t totalFrameSize = connectionState.frame.totalSize();
        if (connectionState.frame.header.control() == kRpcFrameControlCancel)
        {
            // 控制帧不进入服务分发或业务线程池
            const uint64_t reqId = connectionState.frame.header.req_id();
            buffer->retrieve(totalFrameSize);
            connectionState.frame.reset();
            CancelRequest(connectionState.stats, reqId);
            continue;
        }

        // requestBody 需要独立拷贝，交给工作线程后连接缓冲区可能被改写或搬移
        std::string requestBody(base + 4 + connectionState.frame.headerSize,
                                connectionState.frame.header.args_size());
        const int64_t frameStartNs = connectionState.frame.startNs;
        buffer->retrieve(totalFrameSize);

        ProcessRequest(conn, connectionState.stats, connectionState.frame,
                       std::move(requestBody), frameStartNs,
                       std::move(connectionState.frameReservation));
        connectionState.frame.reset();
    }
}

void RpcProvider::ProcessRequest(const TcpConnectionPtr &conn,
                                 const std::shared_ptr<RpcConnStats> &stats,
                                 const RpcFrame &frame,
                                 const std::string &args,
                                 int64_t startNs,
                                 std::unique_ptr<RpcQuotaReservation> reservation)
{
    // 配额已在 OnMessage 预留，这里校验 deadline、服务/方法是否存在，再做解压反序列化
    const RpcFrameHeader &header = frame.header;
    const uint64_t reqId = header.req_id();
    const uint64_t traceId = header.trace_id();
    // 未注册的名称来自网络输入，统一归类以避免指标标签无限增长
    std::string methodKey = "__unknown_request__";
    const int64_t now = RpcProviderSteadyNowNs();

    // ---- deadline_ms 已耗尽：不再消耗业务资源 ----
    int64_t deadlineNs = 0;
    if (header.deadline_ms() > 0)
    {
        deadlineNs = frame.startNs +
                     static_cast<int64_t>(header.deadline_ms()) * 1000000;
        if (now >= deadlineNs)
        {
            RpcMetrics::instance().record("server", methodKey, now - startNs, false, true, false);
            SendError(conn, reqId, traceId, kRpcFrameDeadlineExceeded,
                      "deadline exceeded before dispatch");
            return;
        }
    }

    // ---- 服务 / 方法查找 ----
    auto serviceEntry = m_serviceMap.find(header.service_name());
    if (serviceEntry == m_serviceMap.end())
    {
        RpcMetrics::instance().record("server", methodKey, now - startNs, false, false, false);
        SendError(conn, reqId, traceId, kRpcFrameNotFound,
                  "service or method not found");
        return;
    }
    auto methodEntry = serviceEntry->second.methods.find(header.method_name());
    if (methodEntry == serviceEntry->second.methods.end())
    {
        RpcMetrics::instance().record("server", "__unknown_request__",
                                      now - startNs, false, false, false);
        SendError(conn, reqId, traceId, kRpcFrameNotFound,
                  "service or method not found");
        return;
    }

    methodKey = serviceEntry->first + "." + methodEntry->first;
    google::protobuf::Service *service = serviceEntry->second.service;
    const google::protobuf::MethodDescriptor *method = methodEntry->second;

    if (!reservation)
    {
        LOG_ERROR("missing RPC quota reservation, req_id=%llu",
                  static_cast<unsigned long long>(reqId));
        SendError(conn, reqId, traceId, kRpcFrameServerErr,
                  "request admission state missing");
        return;
    }
    const size_t accountedBytes = reservation->bytes;

    std::shared_ptr<MprpcController> controller(new MprpcController());
    controller->setTraceId(traceId);
    if (header.deadline_ms() > 0)
    {
        // 把剩余预算写进 controller：处理过程中再发起下游 RPC 时可继续透传
        const int64_t remainMs =
            (deadlineNs - RpcProviderSteadyNowNs()) / 1000000;
        controller->SetDeadline(static_cast<uint32_t>(remainMs > 0 ? remainMs : 1));
    }

    std::shared_ptr<RpcActiveCall> activeCall(new RpcActiveCall());
    activeCall->controller = controller;
    bool registeredRequest = false;
    {
        std::lock_guard<std::mutex> lock(stats->activeMu);
        registeredRequest = stats->activeCalls.emplace(reqId, activeCall).second;
    }
    if (!registeredRequest)
    {
        RpcMetrics::instance().record("server", methodKey, now - startNs,
                                      false, false, false);
        LOG_ERROR("duplicate request id=%llu on %s; closing ambiguous connection",
                  static_cast<unsigned long long>(reqId),
                  conn->peerAddress().toIpPort().c_str());
        conn->shutdown();
        return;
    }

    // ---- 解压并反序列化请求 ----
    std::string decompressedArgs;
    const std::string *requestArgs = &args;
    if ((header.flags() & kRpcFrameFlagCompressed) != 0)
    {
        decompressedArgs.resize(header.raw_size());
        size_t decompressedSize = 0;
        if (!DecompressRpcFrameBody(args.data(), args.size(),
                                    &decompressedArgs[0], decompressedArgs.size(),
                                    &decompressedSize) ||
            decompressedSize != header.raw_size())
        {
            RpcMetrics::instance().record("server", methodKey, now - startNs,
                                          false, false, false);
            {
                std::lock_guard<std::mutex> lock(stats->activeMu);
                stats->activeCalls.erase(reqId);
            }
            SendError(conn, reqId, traceId, kRpcFrameBadRequest,
                      "request decompression failed");
            return;
        }
        requestArgs = &decompressedArgs;
    }

    std::unique_ptr<google::protobuf::Message> request(
        service->GetRequestPrototype(method).New());

    if (!request->ParseFromArray(requestArgs->data(),
                                 static_cast<int>(requestArgs->size())))
    {
        RpcMetrics::instance().record("server", methodKey, now - startNs, false, false, false);
        {
            std::lock_guard<std::mutex> lock(stats->activeMu);
            stats->activeCalls.erase(reqId);
        }
        SendError(conn, reqId, traceId, kRpcFrameBadRequest, "request parse error");
        return;
    }
    std::unique_ptr<google::protobuf::Message> response(
        service->GetResponsePrototype(method).New());

    auto *context = new RpcContext();
    context->conn = conn;
    context->reqId = reqId;
    context->traceId = traceId;
    context->stats = stats;
    context->activeCall = activeCall;
    context->accountedBytes = accountedBytes;
    context->methodKey = methodKey;
    context->startNs = startNs;
    context->deadlineNs = deadlineNs;
    context->request = std::move(request);
    context->response = std::move(response);
    context->controller = controller;

    // ---- 移交配额所有权并投递业务线程池 ----
    // 转移后由 OnResponse 负责归还：无论成功、失败还是被取消都只还一次
    reservation->transfer();
    RpcMetrics::instance().inflightUp("server", methodKey);

    google::protobuf::Closure *done =
        google::protobuf::NewCallback(this, &RpcProvider::OnResponse, context);

    const bool queued = m_workers->submit([service, method, context, done]()
                                          {
                                              try
                                              {
                                                  // 请求排队期间若已取消，不再启动业务处理
                                                  if (context->activeCall->state.load(
                                                          std::memory_order_acquire) == 1)
                                                  {
                                                      done->Run();
                                                      return;
                                                  }
                                                  service->CallMethod(method, context->controller.get(),
                                                                      context->request.get(), context->response.get(), done);
                                              }
                                              catch (const std::exception &handlerException)
                                              {
                                                  context->controller->SetFailed(
                                                      std::string("service handler threw: ") +
                                                      handlerException.what());
                                                  done->Run();
                                              }
                                              catch (...)
                                              {
                                                  context->controller->SetFailed("service handler threw");
                                                  done->Run();
                                              } });

    if (!queued)
    {
        // 队列满：429 已在此处发出，标记 rejected 让 OnResponse 跳过响应；
        // 仍要 Run 一次 done，借 OnResponse 归还配额并回收 context
        context->rejected = true;
        RpcMetrics::instance().record("server", methodKey,
                                      RpcProviderSteadyNowNs() - startNs,
                                      false, false, true);
        SendError(conn, reqId, traceId, kRpcFrameServerBusy, "worker queue full");
        done->Run();
    }
}

void RpcProvider::OnResponse(RpcContext *context)
{
    // 业务闭包可能在任意工作线程执行，TcpConnection::send 会负责跨线程投递
    const int64_t now = RpcProviderSteadyNowNs();
    const int64_t latency = now - context->startNs;
    // 完成状态先于响应处理发布，之后到达的取消不再改变结果
    const int callState =
        context->activeCall->state.exchange(2, std::memory_order_acq_rel);

    if (!context->rejected)
    {
        if (callState == 1)
        {
            RpcMetrics::instance().record("server", context->methodKey, latency,
                                          false, false, false);
            SendError(context->conn, context->reqId, context->traceId,
                      kRpcFrameCanceled, "rpc canceled");
        }
        else if (context->deadlineNs > 0 && now > context->deadlineNs)
        {
            RpcMetrics::instance().record("server", context->methodKey, latency, false, true, false);
            char msg[128];
            snprintf(msg, sizeof(msg), "deadline exceeded (trace_id=%lu)",
                     static_cast<unsigned long>(context->traceId));
            SendError(context->conn, context->reqId, context->traceId,
                      kRpcFrameDeadlineExceeded, msg);
        }
        else if (context->controller->Failed())
        {
            RpcMetrics::instance().record("server", context->methodKey, latency, false, false, false);
            SendError(context->conn, context->reqId, context->traceId, kRpcFrameServerErr,
                      context->controller->ErrorText());
        }
        else
        {
            RpcMetrics::instance().record("server", context->methodKey, latency, true, false, false);
            SendResponse(context->conn, context->reqId, context->traceId, context->response.get());
        }
    }

    context->stats->inflight.fetch_sub(1, std::memory_order_release);
    context->stats->inflightBytes.fetch_sub(context->accountedBytes,
                                            std::memory_order_release);
    m_globalInflight.fetch_sub(1, std::memory_order_release);
    m_globalInflightBytes.fetch_sub(context->accountedBytes,
                                    std::memory_order_release);
    {
        std::lock_guard<std::mutex> lock(context->stats->activeMu);
        context->stats->activeCalls.erase(context->reqId);
    }
    RpcMetrics::instance().inflightDown("server", context->methodKey);
    delete context;
}

void RpcProvider::SendResponse(const TcpConnectionPtr &conn, uint64_t reqId, uint64_t traceId,
                               google::protobuf::Message *response)
{
    // 先尝试压缩较大的 body，压缩失败或压缩后未变小时回退到原始 body
    const size_t rawSize = response->ByteSizeLong();
    if (rawSize > kRpcFrameMaxBodySize)
    {
        SendError(conn, reqId, traceId, kRpcFrameServerErr, "response too large");
        return;
    }

    RpcFrameHeader responseHeader;
    responseHeader.set_req_id(reqId);
    responseHeader.set_trace_id(traceId);

    std::string packet;

    // 大包压缩：节省带宽并增加 CPU 开销（阈值和开关可配置）
    if (m_compress && rawSize >= m_compressMin && rawSize > 0)
    {
        std::string body(rawSize, '\0');
        if (response->SerializeToArray(&body[0], static_cast<int>(rawSize)))
        {
            const size_t bound = RpcFrameCompressBound(rawSize);
            std::string compressedBody(bound, '\0');
            size_t compressedSize = 0;
            if (CompressRpcFrameBody(body.data(), rawSize, &compressedBody[0], bound,
                                     m_compressLevel, &compressedSize) &&
                compressedSize < rawSize)
            {
                responseHeader.set_flags(kRpcFrameFlagCompressed);
                responseHeader.set_raw_size(static_cast<uint32_t>(rawSize));
                responseHeader.set_args_size(static_cast<uint32_t>(compressedSize));
                const size_t bodyOffset =
                    BeginEncodeRpcFrame(responseHeader, compressedSize, &packet);
                if (bodyOffset != kRpcFrameInvalidOffset)
                {
                    std::memcpy(&packet[bodyOffset], compressedBody.data(), compressedSize);
                    conn->send(packet);
                    return;
                }
            }
        }
        // 压缩失败 → 走未压缩路径
    }

    responseHeader.set_flags(0);
    responseHeader.set_raw_size(static_cast<uint32_t>(rawSize));
    responseHeader.set_args_size(static_cast<uint32_t>(rawSize));
    const size_t bodyOffset = BeginEncodeRpcFrame(responseHeader, rawSize, &packet);
    if (bodyOffset == kRpcFrameInvalidOffset)
    {
        LOG_ERROR("encode response failed, req_id=%lu", static_cast<unsigned long>(reqId));
        SendError(conn, reqId, traceId, kRpcFrameServerErr,
                  "response frame encoding failed");
        return;
    }
    if (!response->SerializeToArray(&packet[bodyOffset], static_cast<int>(rawSize)))
    {
        LOG_ERROR("serialize response failed, req_id=%lu", static_cast<unsigned long>(reqId));
        SendError(conn, reqId, traceId, kRpcFrameServerErr,
                  "response serialization failed");
        return;
    }
    conn->send(packet);
}

void RpcProvider::SendError(const TcpConnectionPtr &conn, uint64_t reqId, uint64_t traceId,
                            int32_t errCode, const std::string &errMsg)
{
    // 错误响应的 args_size 为 0，错误文本放在 protobuf 帧头中
    RpcFrameHeader errorHeader;
    errorHeader.set_req_id(reqId);
    errorHeader.set_trace_id(traceId);
    errorHeader.set_err_code(errCode);
    errorHeader.set_err_msg(errMsg);
    errorHeader.set_args_size(0);

    std::string packet;
    const size_t bodyOffset = BeginEncodeRpcFrame(errorHeader, 0, &packet);
    if (bodyOffset == kRpcFrameInvalidOffset)
    {
        return;
    }
    conn->send(packet);
}

void RpcProvider::DumpMetrics()
{
    // 定时器在 IO EventLoop 中触发，指标快照自身使用原子计数读取
    RpcMetrics::instance().dump();
}

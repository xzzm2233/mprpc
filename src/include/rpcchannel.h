#pragma once
#include "rpcframe.h"

#include <mymuduo/TcpClient.h>
#include <mymuduo/EventLoop.h>
#include <mymuduo/InetAddress.h>
#include <mymuduo/TcpConnection.h>
#include <mymuduo/Buffer.h>
#include <mymuduo/Timestamp.h>
#include <mymuduo/TimerId.h>

#include <google/protobuf/service.h>
#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>

#include <cstddef>
#include <condition_variable>
#include <functional>
#include <memory>
#include <string>
#include <atomic>
#include <mutex>
#include <unordered_map>
#include <utility>
#include <unordered_set>
#include <vector>

class MprpcController;

// 直连单个服务端的 RPC 通道：维护一条 TcpClient 连接，
// 用 req_id 把并发请求的响应映射回各自的 Closure，并负责超时与协作取消
class MprpcChannel : public google::protobuf::RpcChannel, public std::enable_shared_from_this<MprpcChannel>
{
public:
    // 创建连接到服务端的 RPC 通道，调用 CallMethod 前需用 std::shared_ptr 管理本对象
    // loop 必须在通道销毁前保持有效
    MprpcChannel(EventLoop *loop, const InetAddress &serverAddr);
    // 取消定时器并以失败状态完成所有未结束的调用
    ~MprpcChannel();

    // 序列化并发送 RPC，成功、失败或超时后调用 done
    // 参数校验失败时 done 可能在本函数返回前执行，controller、response 和 done 需保持有效至回调结束
    void CallMethod(const google::protobuf::MethodDescriptor *method,
                    google::protobuf::RpcController *controller,
                    const google::protobuf::Message *request,
                    google::protobuf::Message *response,
                    google::protobuf::Closure *done);

private:
    friend class MprpcDiscoveryChannel;

    struct CallbackOwner
    {
        // TCP 回调只持弱引用，锁定成功后再调用，避免通道销毁后的悬空 this
        std::mutex mutex;                    // 保护弱引用通道所有权
        std::weak_ptr<MprpcChannel> channel; // 通道的共享所有权，回调执行时临时提升
    };

    struct PendingCall;

    // 处理 TCP 连接变化和接收到的响应数据
    void onConnection(const TcpConnectionPtr &conn);
    void onMessage(const TcpConnectionPtr &conn, Buffer *buffer, Timestamp time);
    void onResponse(const RpcFrameHeader &header, const std::string &body);
    // 从待完成表移除请求，并清理尚未发送的请求包
    std::shared_ptr<PendingCall> takePendingCall(uint64_t req_id);
    // 在 EventLoop 中发送请求，连接未就绪时将请求包暂存一次
    void sendRequestInLoop(uint64_t req_id, const std::string &packet);

    // 将取消、超时事件切回 EventLoop 线程处理
    void onCancelCallback(uint64_t req_id);
    void cancelInLoop(uint64_t req_id);
    void onTimeout(uint64_t req_id);
    // 仅请求已发送且连接仍有效时发送协作式取消帧
    void sendCancelInLoop(uint64_t req_id,
                          const std::shared_ptr<PendingCall> &call);
    // 返回待完成表中的调用数，供发现通道判断连接是否可回收
    size_t pendingCallCount() const;

    // controller / response / done 是调用方提供的裸指针，必须保持有效直到 done 被 Run
    struct PendingCall
    {
        google::protobuf::RpcController *controller; // 本次调用使用的控制器
        google::protobuf::Message *response;         // 接收服务端响应的消息
        google::protobuf::Closure *done;             // 调用完成后执行的回调
        TimerId timerId;                             // 本次调用的超时定时器
        std::weak_ptr<TcpConnection> connection;     // 请求发送时使用的连接
        bool queued = false;                         // 请求正在等待连接就绪
        bool sent = false;                           // 请求是否已经发送到服务端
    };

    EventLoop *loop_;                              // 非拥有指针，生命周期由创建方保证
    TcpClient client_;                             // 管理到直连服务端的 TCP 客户端
    std::shared_ptr<CallbackOwner> callbackOwner_; // 为晚到的 TCP 回调保留通道弱引用
    std::mutex disconnectedCallbackMutex_;         // 保护断连回调的设置与读取

    // 从 1 开始递增，保证 req_id 非 0 且在同一通道内唯一
    std::atomic<uint64_t> m_reqId;
    mutable std::mutex m_mutex;                                                // 保护跨线程访问的待完成调用表
    std::unordered_map<uint64_t, std::shared_ptr<PendingCall>> m_pendingCalls; // 按请求 ID 保存待完成调用
    RpcFrame responseFrame_;                                                   // 按连接保留响应半包解析进度

    // 暂存尚未发送的请求包，连接建立后按 req_id 检查 m_pendingCalls 再发送
    std::vector<std::pair<uint64_t, std::string>> m_unsentPackets; // 等待发送的请求 ID 与数据包
    // 发现实例摘除时，在连接真正断开后通知外层回收子通道
    std::function<void()> disconnectedCallback_; // TCP 断连时通知发现通道回收客户端
};

// 通过 ZooKeeper 的服务和方法子节点发现实例，并按请求轮询实例
// 参数 serviceName 使用包含包名的 protobuf 完整名称
// 构造时最多等待 ZooKeeper 连接超时，调用期间应由 std::shared_ptr 保持对象有效
class MprpcDiscoveryChannel : public google::protobuf::RpcChannel,
                              public std::enable_shared_from_this<MprpcDiscoveryChannel>
{
public:
    MprpcDiscoveryChannel(EventLoop *loop, const std::string &serviceName,
                          double zkConnectTimeoutSec = 10.0);
    ~MprpcDiscoveryChannel();

    // 按方法轮询 ZooKeeper 发现的实例，无可用实例时立即失败
    // 参数校验失败时 done 可能同步执行，controller、response 和 done 需保持有效至回调结束
    void CallMethod(const google::protobuf::MethodDescriptor *method,
                    google::protobuf::RpcController *controller,
                    const google::protobuf::Message *request,
                    google::protobuf::Message *response,
                    google::protobuf::Closure *done) override;

private:
    friend class DiscoveryDone;

    // 读取方法实例并续订对应路径的 watch
    void RefreshMethod(const std::string &methodKey, const std::string &path);
    // 校验、排序并应用实例列表，然后安排回收不再使用的连接
    void ApplyEndpointUpdate(const std::string &methodKey,
                             const std::vector<std::string> &children);
    // 将连接回收任务切回 EventLoop 执行
    void SchedulePrune();
    // 断开无可用实例引用且没有待完成调用的客户端
    void PruneRetiredClients();
    // 校验 IPv4:port 格式并转换为 InetAddress
    bool ParseEndpoint(const std::string &endpoint, InetAddress *address) const;

    EventLoop *loop_;                  // 调度 TCP 回调和发现通道清理任务的事件循环
    const std::string serviceName_;    // 当前发现通道对应的服务名
    const double zkConnectTimeoutSec_; // 传给 ZkClient::Start 的连接等待超时（秒）

    mutable std::mutex discoveryMutex_;   // 保护发现实例和 watch 初始化状态
    std::condition_variable watchInitCv_; // 等待首次 watch 初始化完成

    std::unordered_map<std::string, std::vector<std::string>> methodEndpoints_; // 方法对应的已发现实例
    std::unordered_map<std::string, size_t> nextEndpoint_;                      // 每个方法下一次轮询的实例下标
    std::unordered_map<std::string, std::shared_ptr<MprpcChannel>> clients_;    // endpoint 对应的复用客户端
    std::unordered_set<std::string> watchedPaths_;                              // 已建立或正在建立订阅的 ZooKeeper 路径
    std::unordered_set<std::string> initializingWatchPaths_;                    // 正在首次读取实例的 ZooKeeper 路径
    bool zkReady_ = false;                                                      // ZooKeeper 会话是否已经连接
};

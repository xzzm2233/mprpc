#pragma once
#include <google/protobuf/service.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <mutex>
#include <string>
#include <vector>

class MprpcController : public google::protobuf::RpcController
{
public:
    // Protobuf RPC 控制器扩展：承载错误、取消、超时预算和 trace ID
    MprpcController();
    ~MprpcController();

    // 清空上一次调用的状态，以便安全复用控制器
    void Reset();
    // ---- 失败状态：Failed() 查询、ErrorText() 读取原因、SetFailed() 记录失败 ----
    bool Failed() const;
    std::string ErrorText() const;
    void SetFailed(const std::string &reason);

    // 发起一次协作式取消，已注册回调在调用 StartCancel 的线程执行
    void StartCancel();
    // 查询当前调用是否已请求取消
    bool IsCanceled() const;

    // 客户端取消会通知服务端，服务端 Service::CallMethod() 应检查 IsCanceled() 或注册回调，
    // 取消是协作式的，不会强制终止正在运行的业务线程
    // 回调在触发取消的线程执行，若注册时已取消则在注册线程立即执行
    void setCancelCallback(std::function<void()> cb);
    void NotifyOnCancel(google::protobuf::Closure *callback) override;

    // ---- 客户端侧：本次调用的超时预算（毫秒），0 表示使用 channel 默认值 ----
    void SetRpcTimeoutMs(int64_t ms);
    int64_t RpcTimeoutMs() const;

    // ---- 服务端侧：上游透传的 deadline_ms ----
    // 收到请求时调用：记录剩余预算与起始时刻
    void SetDeadline(uint32_t deadlineMs);
    // 剩余预算（毫秒），返回 <0 表示 deadlineMs_ 未设置（无限制）
    // 已经超时则返回 0
    int64_t RemainingMs() const;
    bool HasDeadline() const { return deadlineMs_.load(std::memory_order_relaxed) > 0; }

    void setTraceId(uint64_t id) { traceId_.store(id, std::memory_order_relaxed); }
    uint64_t traceId() const { return traceId_.load(std::memory_order_relaxed); }

    // 保存调用幂等标志，该标志不会触发框架自动重试
    void SetIdempotent(bool idempotent)
    {
        idempotent_.store(idempotent, std::memory_order_relaxed);
    }
    bool Idempotent() const { return idempotent_.load(std::memory_order_relaxed); }

private:
    std::atomic<bool> m_failed;                                     // 当前调用是否设置了失败状态
    std::atomic<bool> m_canceled;                                   // 当前调用是否已请求取消
    mutable std::mutex mu_;                                         // 保护 m_errText / m_cancelCallback
    std::string m_errText;                                          // 失败原因
    std::function<void()> m_cancelCallback;                         // channel 注册的一次性取消回调
    std::vector<google::protobuf::Closure *> m_cancelNotifications; // 等待取消通知的 protobuf 回调

    std::atomic<int64_t> rpcTimeoutMs_{0};    // 客户端超时配置，0 表示通道默认值
    std::atomic<int64_t> deadlineMs_{0};      // 上游透传的剩余调用预算
    std::atomic<int64_t> deadlineStartNs_{0}; // 服务端记录 deadlineMs_ 的单调时钟起点
    std::atomic<uint64_t> traceId_{0};        // 请求追踪标识
    std::atomic<bool> idempotent_{false};     // 调用方标记幂等，但框架不据此自动重试

    static int64_t steadyNowNs();
};

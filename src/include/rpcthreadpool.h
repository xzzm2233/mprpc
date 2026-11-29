#pragma once
// 有界业务线程池：把耗时的业务 handler 从 IO 线程剥离
// 队列满时 submit 返回 false，由上层做准入控制（返回 429）

#include <atomic>
#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

class RpcThreadPool
{
public:
    // maxQueue 限制等待执行的任务数，不包含正在运行的任务
    RpcThreadPool(size_t threadNum, size_t maxQueue);
    ~RpcThreadPool();

    void start(); // 幂等启动固定数量的工作线程
    void stop();  // 停止接收任务，排空队列后等待工作线程退出

    // 队列满返回 false（不阻塞调用方）
    bool submit(std::function<void()> task);

    size_t pending() const; // 当前排队任务数
    // 返回线程池生命周期内因队列已满或线程池停止而拒绝的提交总数
    uint64_t rejected() const { return rejected_.load(std::memory_order_relaxed); }

private:
    void workerLoop();

    const size_t threadNum_; // 固定创建的工作线程数
    const size_t maxQueue_;  // 等待执行任务的最大队列长度

    mutable std::mutex mu_;                   // 保护队列、停止标志和等待条件
    std::condition_variable cv_;              // 通知工作线程有任务或线程池停止
    std::deque<std::function<void()>> queue_; // 待执行任务队列
    bool stopping_ = false;                   // 在 mu_ 保护下访问
    std::vector<std::thread> workers_;        // 固定工作线程集合

    std::atomic<uint64_t> rejected_{0}; // 生命周期内拒绝的任务提交次数
};

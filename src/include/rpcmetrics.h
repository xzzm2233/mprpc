#pragma once
// 轻量 RPC 指标：按方法统计 QPS / 错误 / 超时 / 在途数 / 延迟分位数
// 全进程单例，Entry 创建后地址稳定，可无锁读取，dump() 输出到日志

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

class RpcMetrics
{
public:
    static RpcMetrics &instance();

    // scope 用 client/server 区分客户端和服务端，method 表示服务方法或内部事件名
    void record(const std::string &scope, const std::string &method,
                int64_t latencyNs, bool ok, bool timeout, bool busy);

    // 维护按 scope 和方法区分的当前在途数及峰值
    void inflightUp(const std::string &scope, const std::string &method);
    void inflightDown(const std::string &scope, const std::string &method);

    // 输出一次指标快照（日志）
    void dump();

private:
    RpcMetrics() = default;

    // 延迟直方图：64ns 至 2^35ns（约 34 秒），使用对数分桶
    static constexpr int kBaseBucket = 6;
    static constexpr int kBucketCount = 30;

    struct Entry
    {
        std::atomic<uint64_t> calls{0};              // 本维度累计调用数
        std::atomic<uint64_t> errors{0};             // 本维度累计业务或解析错误数
        std::atomic<uint64_t> timeouts{0};           // 本维度累计超时数
        std::atomic<uint64_t> busy{0};               // 本维度累计容量拒绝数
        std::atomic<uint64_t> inflight{0};           // 当前在途调用数
        std::atomic<uint64_t> inflightPeak{0};       // 在途调用峰值
        std::atomic<uint64_t> latencyTotalNs{0};     // 累计调用延迟
        std::atomic<uint64_t> latencyMaxNs{0};       // 最大调用延迟
        std::atomic<uint64_t> buckets[kBucketCount]; // 每个对数延迟区间的样本数
    };

    Entry *get(const std::string &scope, const std::string &method);
    static int bucketOf(int64_t ns);

    std::mutex mu_;                                         // 保护指标条目表及条目创建
    std::map<std::string, std::unique_ptr<Entry>> entries_; // 按 scope 和 method 保存指标条目
    // 方法维度达到上限后汇总到此项，避免指标标签导致内存无限增长
    std::unique_ptr<Entry> overflowEntry_;
};

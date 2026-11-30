#pragma once

#include "rpcheader.pb.h"

#include <cstddef>
#include <cstdint>
#include <string>

// 单帧限制：解析网络数据前先校验，避免异常长度导致过量分配
const uint32_t kRpcFrameMaxHeaderSize = 1u * 1024 * 1024;      // 单个 protobuf 帧头长度上限
const uint32_t kRpcFrameMaxBodySize = 64u * 1024 * 1024;       // args_size 与 raw_size 的单帧上限
const uint32_t kRpcFrameFlagCompressed = 0x0001;               // 请求或响应消息体使用 Zstandard 压缩
const uint32_t kRpcFrameControlCancel = 1;                     // RpcHeader.control 字段：协作式取消通知
const size_t kRpcFrameInvalidOffset = static_cast<size_t>(-1); // 帧编码失败时的哨兵偏移

// 与 RpcHeader.err_code 共用的 RPC 错误码
enum RpcFrameErrCode : int32_t
{
    kRpcFrameOk = 0,                 // RPC 成功
    kRpcFrameBadRequest = 400,       // 请求或响应数据非法
    kRpcFrameNotFound = 404,         // 服务或方法不存在
    kRpcFrameCanceled = 499,         // 调用被协作取消
    kRpcFrameServerBusy = 429,       // 服务端容量或背压拒绝
    kRpcFrameDeadlineExceeded = 408, // 调用 deadline_ms 已耗尽
    kRpcFrameServerErr = 500,        // 服务端处理失败
};

typedef mprpc::RpcHeader RpcFrameHeader;

// 解码 protobuf 帧头，并校验 args_size、raw_size 和压缩标记
bool DecodeRpcFrameHeader(const char *data, size_t len, RpcFrameHeader *header);

// 写入 4 字节大端帧头长度、protobuf 帧头及预留 body 空间
// 返回消息体写入偏移，参数非法时返回 kRpcFrameInvalidOffset
size_t BeginEncodeRpcFrame(const RpcFrameHeader &header, size_t bodyLen,
                           std::string *out);

// 增量解析结果：完整帧、需要更多字节或遇到非法数据
enum class RpcFrameFeedResult
{
    kNeedMore,
    kReady,
    kError,
};

struct RpcFrame
{
    // 每条 TCP 连接持有一个解析状态，按长度前缀、帧头和消息体依次推进
    enum Stage
    {
        kSize,
        kHeader,
        kBody
    };

    Stage stage = kSize;     // 当前增量解析阶段
    uint32_t headerSize = 0; // 已从长度前缀读取的帧头大小
    RpcFrameHeader header;   // 当前帧解析出的 protobuf 帧头
    // 读齐 4 字节长度前缀时的 steady_clock 纳秒时间，是延迟统计和 deadline 的起点
    int64_t startNs = 0;

    // 丢弃当前帧进度，准备解析下一帧
    void reset() { *this = RpcFrame(); }

    // body() 返回当前可读缓冲区中的消息体起始地址
    const char *body(const char *readableBase) const
    {
        return readableBase + 4 + headerSize;
    }
    // 返回长度前缀、帧头和 args_size 消息体的总字节数
    size_t totalSize() const
    {
        return 4u + headerSize + header.args_size();
    }
};

// 从 readable 字节流中尝试解析一帧，data 必须从当前帧起始位置开始
RpcFrameFeedResult FeedRpcFrame(const char *data, size_t readable,
                                RpcFrame *frame);

// Zstandard 消息体压缩和解压辅助函数
size_t RpcFrameCompressBound(size_t srcLen);
// dstCap 是目标缓冲区容量，成功时通过 outLen 返回实际压缩长度
bool CompressRpcFrameBody(const void *src, size_t srcLen, void *dst,
                          size_t dstCap, int level, size_t *outLen);
// dstCap 是目标缓冲区容量，成功时通过 outLen 返回实际解压长度
bool DecompressRpcFrameBody(const void *src, size_t srcLen, void *dst,
                            size_t dstCap, size_t *outLen);

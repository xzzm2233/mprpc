#pragma once
#include "rpcconfig.h"

// RPC 框架入口：负责初始化配置，并提供进程级配置访问
class MprpcApplication
{
public:
    // 从命令行读取配置文件路径（-i <configfile>）并加载配置
    static void Init(int argc, char **argv);

    // 返回不可复制的进程级应用实例
    static MprpcApplication &GetInstance();

    // 返回 Init() 加载的全局配置对象
    static MprpcConfig &GetConfig();

private:
    static MprpcConfig m_config; // 进程级共享配置实例
    MprpcApplication() {}        // 应用入口仅允许通过静态接口访问

    MprpcApplication(const MprpcApplication &) = delete;
    MprpcApplication(MprpcApplication &&) = delete;
};

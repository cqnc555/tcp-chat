# 🚀 Go TCP Chat Room (TCP 并发聊天室)

![Go Version](https://img.shields.io/badge/Go-1.18%2B-blue) ![License](https://img.shields.io/badge/License-MIT-green)

## 📖 项目简介

这是一个基于 **Go 语言标准库 (`net`)** 实现的轻量级 TCP 聊天服务器。

该项目不仅仅是一个聊天室，更是学习 **Go 高并发模式** 和 **网络编程** 的经典练手案例。它摒弃了传统的“锁”机制（Mutex），完全采用 Go 推荐的 **CSP（通信顺序进程）模型**，即“通过通信来共享内存”。

该项目是通往 **Geth (Go-Ethereum)** 源码研读之路的基础，模拟了区块链节点 P2P 通信的核心逻辑。

## ✨ 核心特性

* **纯 TCP 协议**：基于长连接，无 HTTP 开销，支持 `Telnet` 或 `Netcat` 直接连接。
* **IO 多路复用**：使用 `select` 关键字同时处理广播、用户进入、用户退出事件。
* **无锁设计 (Lock-Free)**：使用 `channel` 管理全局状态，避免了多线程死锁风险。
* **防阻塞广播**：采用带缓冲的 Channel 和非阻塞发送，防止单个“卡顿”用户拖慢整个服务器。

## 🏗️ 架构设计 (核心考点)

整个系统由 **三个核心部分** 组成，形成了一个完整的闭环：

```mermaid
graph TD
    Client[客户端 (Netcat/Telnet)] --TCP连接--> Handler[HandleConn 协程]
    
    subgraph "Server Internal (Go Runtime)"
        Handler --读取消息--> MSG_CHAN(messages channel)
        Handler --用户上线--> ENTER_CHAN(entering channel)
        Handler --用户下线--> LEAVE_CHAN(leaving channel)
        
        MSG_CHAN --> Broadcaster[Broadcaster 单线程管理员]
        ENTER_CHAN --> Broadcaster
        LEAVE_CHAN --> Broadcaster
        
        Broadcaster --分发消息--> UserChan1[用户专属 Channel]
        Broadcaster --分发消息--> UserChan2[用户专属 Channel]
    end
    
    UserChan1 --写入消息--> Handler
    UserChan2 --写入消息--> Handler
    Handler --TCP Write--> Client
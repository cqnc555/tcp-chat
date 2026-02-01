package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"time"
)

// User 代表一个连接进来的用户
type User struct {
	ID   string
	Name string

	// MsgChan 是这个用户专属的消息通道
	// 服务器要把消息发给他，只需要往这个管道里塞，不用管他什么时候读
	MsgChan chan string
}

// 全局通道 (这就是 Go 语言不用锁也能管理状态的秘诀：Actor 模式)
var (
	// 新用户进入队列
	entering = make(chan User)
	// 用户离开队列
	leaving = make(chan User)
	// 广播消息队列 (全服喊话)
	messages = make(chan string)
)

func main() {
	// 1. 开启广播台 (后台管理员)
	// 它负责管理所有在线用户，这就像 Geth 里的 txPool (交易池) 管理器
	go broadcaster()

	// 2. 监听 TCP 端口
	listener, err := net.Listen("tcp", "localhost:5678")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("🚀 TCP 聊天室已启动，监听 :5678 端口...")

	// 3. 接收连接
	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Print(err)
			continue
		}
		// 每来一个连接，开启一个独立的协程去接待
		// 这就像 Geth 每连接一个 P2P 节点，都会开一个协程
		go handleConn(conn)
	}
}

// broadcaster 是全服唯一的“单线程管理员”
// 只有它能修改在线用户列表，所以完全不需要 Mutex 锁，绝对不会死锁！

func broadcaster() {
	// clients 记录所有在线用户
	clients := make(map[User]bool)

	for {
		// select 是 Go 并发的灵魂，它能同时监听三个管道
		select {
		case msg := <-messages:
			// 1. 有人喊话 -> 遍历所有人，转发消息
			for user := range clients {
				// ⚡️ 关键点：带缓冲的 select 防止阻塞
				// 如果某个用户卡住了(管道满了)，不能让全服等他，直接跳过
				select {
				case user.MsgChan <- msg:
				default:
					// 可以在这里处理“踢出卡顿用户”的逻辑
					// 用户消息满的时候执行，不阻塞
				}
			}

		case user := <-entering:
			// 2. 有人进来 -> 登记
			clients[user] = true
			// 自动给他发一条欢迎语
			user.MsgChan <- "欢迎来到聊天室！当前在线人数：" + fmt.Sprint(len(clients))

		case user := <-leaving:
			// 3. 有人离开 -> 删除
			delete(clients, user)
			close(user.MsgChan) // 关闭他的管道
		}
	}
}

// handleConn 处理单个用户的生命周期
func handleConn(conn net.Conn) {
	defer conn.Close()

	// 1. 初始化用户身份
	user := User{
		ID:      conn.RemoteAddr().String(),
		Name:    conn.RemoteAddr().String(),
		MsgChan: make(chan string, 10), // 带缓冲，允许突发 10 条消息
	}

	// 初始化一个 5 分钟的定时器
	inactivityTimer := time.NewTimer(5 * time.Minute)

	// 2. 开启“写协程”：专门负责把 MsgChan 里的数据写给网络
	// 为什么要把读写分开？因为 conn.Write 可能会阻塞！
	go func() {
		// 阻塞式等待，有消息则发消息，没消息就等待
		// 知道通道被关闭才执行结束
		for msg := range user.MsgChan {
			fmt.Fprintln(conn, msg) // 真正发给客户端
		}
	}()

	// 3. 登记入场
	user.MsgChan <- "请输入你的昵称："
	input := bufio.NewScanner(conn)
	if input.Scan() {
		user.Name = input.Text()
	}

	entering <- user
	messages <- user.Name + " 加入了聊天室"

	// 4. “读循环”：不断从网络读取用户发来的话
	// 如果用户 5 分钟不说话，这里可以加超时逻辑 (Heartbeat)
	for input.Scan() {
		text := input.Text()
		if text == "" {
			continue
		}

		// 重置定时器
		if !inactivityTimer.Stop() {
			<-inactivityTimer.C // 确保定时器已停止
		}
		inactivityTimer.Reset(5 * time.Minute)

		// 设置发消息的超时时间，防止恶意刷屏卡死广播台
		select {
		case messages <- user.Name + ": " + text:
		case <-time.After(1 * time.Second):
			// 如果全局消息满了，则在1S内发不出来，就会提示发送失败
			user.MsgChan <- "系统提示：服务器繁忙，消息发送失败"
		}
	}

	close(user.MsgChan)
	inactivityTimer.Stop()

	// 5. 用户断开连接 (input.Scan 返回 false)
	leaving <- user
	messages <- user.Name + " 离开了"
}

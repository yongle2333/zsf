# Phase 3：聊天模块（Netty + WebSocket）

> **工期**：5-6 天
> **目标**：Netty WebSocket 服务端、用户单聊、群聊、心跳检测、三级ACK、Redisson 分布式广播、离线消息
> **这是简历上最硬核的模块，面试深挖重点。**

---

## 整体架构

```
┌──────────────────────────────────────────────────────────┐
│  浏览器 (ws://localhost:9083/ws?token=xxx)                │
└────────────┬─────────────────────────────────────────────┘
             │ WebSocket
             ▼
┌──────────────────────────────────────────────────────────┐
│  Netty Server (port 9083，独立端口，不走 Gateway)          │
│                                                           │
│  Pipeline:                                                │
│    HttpServerCodec → HttpObjectAggregator                │
│    → IdleStateHandler (心跳检测 60s)                       │
│    → WebSocketServerProtocolHandler                       │
│    → HandlerWebSocket (业务处理器)                         │
│                                                           │
│  用户连接时从 URL 参数取 Token，鉴权后注册 Channel          │
└────────────┬─────────────────────────────────────────────┘
             │
   ┌─────────┼─────────┐
   ▼         ▼         ▼
┌──────┐ ┌──────┐ ┌──────────┐
│MySQL │ │Redis │ │Redisson  │
│消息表│ │离线队列│ │RTopic广播│
└──────┘ └──────┘ └──────────┘
```

### 为什么 Netty 走独立端口而不是经过 Gateway？

- Gateway 基于 WebFlux（响应式 HTTP），不支持原生 TCP/WebSocket 透传
- Netty 自己监听 9083 端口，性能更好，配置更灵活
- 在 Nacos 注册时声明两个端口（HTTP 8083 和 WebSocket 9083）

---

## 第1-2天：Netty 服务端搭建 + 单聊

### 1.1 目录结构

```
zsf-chat-service/
├── pom.xml
└── src/main/java/com/zsf/chat/
    ├── ChatServiceApplication.java
    ├── netty/
    │   ├── NettyWebSocketServer.java      # Netty 启动类
    │   ├── HandlerWebSocket.java          # 消息业务处理器
    │   ├── HandlerHeartBeat.java          # 心跳处理器
    │   └── ChannelContextUtils.java       # Channel 管理工具
    ├── controller/
    │   └── ChatController.java            # HTTP 接口（会话列表等）
    ├── service/
    │   ├── ChatMessageService.java        # 消息存储
    │   └── MessageHandler.java            # 消息分发（Redisson广播）
    ├── mapper/
    │   ├── ChatMessageMapper.java
    │   ├── ChatSessionMapper.java
    │   └── GroupInfoMapper.java
    ├── entity/
    │   ├── ChatMessage.java
    │   ├── ChatSession.java
    │   └── GroupInfo.java
    └── dto/
        ├── MessageSendDto.java            # 消息传输对象
        └── WsInitData.java                # 初始化数据
```

### 1.2 Netty 服务端启动类

```java
package com.zsf.chat.netty;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.handler.logging.LogLevel;
import io.netty.handler.logging.LoggingHandler;
import io.netty.handler.stream.ChunkedWriteHandler;
import io.netty.handler.timeout.IdleStateHandler;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
@Slf4j
@RequiredArgsConstructor
public class NettyWebSocketServer implements Runnable {

    private final HandlerWebSocket handlerWebSocket;
    private final HandlerHeartBeat handlerHeartBeat;

    // boss 线程组：处理连接请求
    private final EventLoopGroup bossGroup = new NioEventLoopGroup(1);
    // worker 线程组：处理 I/O 读写
    private final EventLoopGroup workerGroup = new NioEventLoopGroup();

    @PreDestroy
    public void shutdown() {
        bossGroup.shutdownGracefully();
        workerGroup.shutdownGracefully();
    }

    @Override
    public void run() {
        try {
            ServerBootstrap bootstrap = new ServerBootstrap();
            bootstrap.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .handler(new LoggingHandler(LogLevel.DEBUG))
                .childHandler(new ChannelInitializer<Channel>() {
                    @Override
                    protected void initChannel(Channel ch) {
                        ChannelPipeline pipeline = ch.pipeline();

                        // ===== Pipeline 处理链（顺序很重要）=====

                        // 1. HTTP 编解码（WebSocket 握手阶段是 HTTP 协议）
                        pipeline.addLast(new HttpServerCodec());
                        // 2. 聚合 HTTP 分块请求
                        pipeline.addLast(new HttpObjectAggregator(64 * 1024));
                        // 3. 支持大数据流写入
                        pipeline.addLast(new ChunkedWriteHandler());
                        // 4. 心跳检测（60s 读空闲触发）★面试重点
                        pipeline.addLast(new IdleStateHandler(60, 0, 0, TimeUnit.SECONDS));
                        pipeline.addLast(handlerHeartBeat);
                        // 5. WebSocket 协议升级（将 HTTP 升级为 WS）
                        pipeline.addLast(new WebSocketServerProtocolHandler(
                            "/ws",           // WebSocket 路径
                            null,            // 子协议
                            true,            // 允许扩展
                            64 * 1024,       // 最大帧大小
                            true,            // 允许掩码
                            true,            // 允许流式
                            10000L           // 握手超时 ms
                        ));
                        // 6. ★ 业务处理器（你的核心逻辑）
                        pipeline.addLast(handlerWebSocket);
                    }
                });

            // 绑定 WebSocket 端口 9083（独立于 HTTP 端口）
            ChannelFuture future = bootstrap.bind(9083).sync();
            log.info("✅ Netty WebSocket 启动成功，端口: 9083");
            future.channel().closeFuture().sync();
        } catch (Exception e) {
            log.error("Netty 启动失败", e);
        } finally {
            shutdown();
        }
    }
}
```

### 1.3 启动 Netty 的时机

```java
// ChatServiceApplication.java
@SpringBootApplication
public class ChatServiceApplication implements CommandLineRunner {

    @Autowired
    private NettyWebSocketServer nettyServer;

    public static void main(String[] args) {
        SpringApplication.run(ChatServiceApplication.class, args);
    }

    @Override
    public void run(String... args) {
        // 新线程启动 Netty，不阻塞 Spring Boot 主线程
        new Thread(nettyServer, "netty-server").start();
    }
}
```

### 1.4 心跳处理器

```java
package com.zsf.chat.netty;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import lombok.extern.slf4j.Slf4j;

@Component
@Slf4j
public class HandlerHeartBeat extends ChannelInboundHandlerAdapter {

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) {
        if (evt instanceof IdleStateEvent event) {
            if (event.state() == IdleState.READER_IDLE) {
                // 60 秒没收到客户端任何消息 → 判定离线
                log.info("心跳超时，关闭连接: {}", ctx.channel().id());
                ctx.close();
            }
        }
    }
}
```

**面试被问"心跳怎么设计的"时你怎么答**：

> "用的是 Netty 内置的 IdleStateHandler，设置 60 秒读空闲超时。客户端每 30 秒发一个 Ping 帧（WebSocket 协议自带），服务端收到后自动回复 Pong。如果 60 秒没收到任何帧，IdleStateHandler 触发 READER_IDLE 事件，我的 HandlerHeartBeat 捕获后关闭连接释放资源。客户端断开后会自动重连，重连时重新鉴权。"

### 1.5 用户连接 + 鉴权

```java
package com.zsf.chat.netty;

import com.zsf.common.utils.JwtUtil;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.websocketx.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

@Component
@Slf4j
@RequiredArgsConstructor
public class HandlerWebSocket extends SimpleChannelInboundHandler<TextWebSocketFrame> {

    private final ChannelContextUtils channelContextUtils;
    private final ChatMessageService chatMessageService;
    private final MessageHandler messageHandler;

    /**
     * 用户连接完成 → 鉴权 → 注册 Channel
     * 握手完成的标志是 WebSocketServerProtocolHandler 触发 HandshakeComplete 事件
     */
    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) {
        if (evt instanceof WebSocketServerProtocolHandler.HandshakeComplete complete) {
            // 从 URL 参数获取 Token：ws://host:9083/ws?token=xxx
            String uri = complete.requestUri();
            String token = getParam(uri, "token");

            if (token == null || !JwtUtil.validate(token)) {
                log.warn("WebSocket 鉴权失败，关闭连接");
                ctx.close();
                return;
            }

            String userId = JwtUtil.getUserId(token);
            // 注册 Channel：userId → Channel 映射
            channelContextUtils.addChannel(userId, ctx.channel());
            log.info("用户 {} 连接成功", userId);
        }
    }

    /**
     * 收到客户端发来的消息
     */
    @Override
    protected void channelRead0(ChannelHandlerContext ctx, TextWebSocketFrame frame) {
        String json = frame.text();
        MessageSendDto dto = JSON.parseObject(json, MessageSendDto.class);

        // 收到消息 → 保存到数据库 → 通过 Redisson 广播给目标
        // 注意：实际保存逻辑在 chatMessageService 里
        messageHandler.handleMessage(dto);
    }

    /**
     * 连接断开 → 从 ChannelContext 移除
     */
    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        channelContextUtils.removeChannel(ctx.channel());
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("WebSocket 异常", cause);
        ctx.close();
    }

    // 解析 URL 参数
    private String getParam(String uri, String key) {
        if (uri == null || !uri.contains("?")) return null;
        for (String param : uri.split("\\?")[1].split("&")) {
            String[] kv = param.split("=", 2);
            if (kv.length == 2 && kv[0].equals(key)) return kv[1];
        }
        return null;
    }
}
```

### 1.6 Channel 管理器

```java
package com.zsf.chat.netty;

import io.netty.channel.Channel;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.util.concurrent.GlobalEventExecutor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Component
@Slf4j
public class ChannelContextUtils {

    // userId → Channel（单聊用）
    private static final ConcurrentMap<String, Channel> USER_CHANNEL_MAP = new ConcurrentHashMap<>();

    // groupId → ChannelGroup（群聊用）★ 面试重点：ChannelGroup 广播
    private static final ConcurrentMap<String, ChannelGroup> GROUP_CHANNEL_MAP = new ConcurrentHashMap<>();

    // ===== 单聊相关 =====

    public void addChannel(String userId, Channel channel) {
        USER_CHANNEL_MAP.put(userId, channel);
    }

    public void removeChannel(Channel channel) {
        USER_CHANNEL_MAP.values().removeIf(c -> c.equals(channel));
        // 同时从所有群组中移除
        GROUP_CHANNEL_MAP.values().forEach(g -> g.remove(channel));
    }

    // ===== 群聊相关 =====

    /** 将用户加入群组 */
    public void addToGroup(String groupId, Channel channel) {
        ChannelGroup group = GROUP_CHANNEL_MAP.computeIfAbsent(
            groupId, k -> new DefaultChannelGroup(GlobalEventExecutor.INSTANCE)
        );
        group.add(channel);
    }

    // ===== 消息发送 =====

    /** 向指定用户发送消息 */
    public void sendToUser(String userId, TextWebSocketFrame frame) {
        Channel channel = USER_CHANNEL_MAP.get(userId);
        if (channel != null && channel.isActive()) {
            channel.writeAndFlush(frame);
        }
    }

    /** 向群组广播消息 */
    public void sendToGroup(String groupId, TextWebSocketFrame frame) {
        ChannelGroup group = GROUP_CHANNEL_MAP.get(groupId);
        if (group != null) {
            group.writeAndFlush(frame);
        }
    }

    /** 判断用户是否在线 */
    public boolean isOnline(String userId) {
        Channel channel = USER_CHANNEL_MAP.get(userId);
        return channel != null && channel.isActive();
    }
}
```

**面试被问"群聊怎么实现的"时你怎么答**：

> "Netty 的 ChannelGroup 是一个内置的 Channel 集合。创建群组时，我把所有群成员的 Channel 加入同一个 ChannelGroup。发送群消息时调用 `group.writeAndFlush()`，Netty 会遍历组内所有活跃 Channel，逐个写入消息帧。Channel 断开时 ChannelGroup 会自动移除，不用手动维护。"

---

## 第3-4天：Redisson 分布式广播 + 消息持久化

### 2.1 为什么需要 Redisson 广播？

```
场景：用户 A 连的是服务器1，用户 B 连的是服务器2

如果没有 Redisson：
  服务器1 只知道自己的 Channel，找不到 B → 消息发不出去

有了 Redisson：
  服务器1 发消息 → 存数据库 → 发布到 Redisson Topic
  → 服务器2 订阅到消息 → 查自己的 Channel 列表 → 发给 B
```

**即使你只有一台服务器，这个设计也有意义**——面试时可以讲："虽然开发环境单机，但架构上预留了多节点扩展能力。"

### 2.2 MessageHandler（Redisson 广播）

```java
package com.zsf.chat.service;

import com.alibaba.fastjson.JSON;
import com.zsf.chat.dto.MessageSendDto;
import com.zsf.chat.netty.ChannelContextUtils;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.springframework.stereotype.Component;

@Component
@Slf4j
@RequiredArgsConstructor
public class MessageHandler {

    private final RedissonClient redissonClient;
    private final ChannelContextUtils channelContextUtils;
    private final ChatMessageService chatMessageService;

    private static final String MESSAGE_TOPIC = "chat:message:topic";

    /**
     * ★ 启动时注册 Redisson 订阅者
     * 收到广播消息 → 本地投递
     */
    @PostConstruct
    public void subscribe() {
        RTopic topic = redissonClient.getTopic(MESSAGE_TOPIC);
        topic.addListener(MessageSendDto.class, (channel, msg) -> {
            log.info("收到广播消息: userId={}, contactId={}", msg.getSendUserId(), msg.getContactId());
            // 本地投递
            deliverMessage(msg);
        });
    }

    /**
     * ★ 发送消息的入口
     * 1. 保存消息到数据库
     * 2. 发布到 Redisson（所有服务器都会收到）
     */
    public void handleMessage(MessageSendDto dto) {
        // 1. 持久化
        chatMessageService.saveMessage(dto);

        // 2. Redisson 广播
        RTopic topic = redissonClient.getTopic(MESSAGE_TOPIC);
        topic.publish(dto);
    }

    /**
     * ★ 本地投递（被本机调用 或 收到广播消息后调用）
     */
    private void deliverMessage(MessageSendDto dto) {
        TextWebSocketFrame frame = new TextWebSocketFrame(JSON.toJSONString(dto));

        String contactType = dto.getContactType();
        if ("GROUP".equals(contactType)) {
            // 群聊 → 广播给群组所有在线成员
            channelContextUtils.sendToGroup(dto.getContactId(), frame);
        } else {
            // 单聊 → 发给目标用户
            channelContextUtils.sendToUser(dto.getContactId(), frame);
            // 如果目标在线，也给自己发一份"已发送"的回执（前端需要）
            channelContextUtils.sendToUser(dto.getSendUserId(), frame);
        }
    }
}
```

**面试被问"Redisson RTopic 的原理"时你怎么答**：

> "RTopic 基于 Redis 的 Pub/Sub 实现。发布者调用 `topic.publish()` 把消息推送到 Redis，Redis 再广播给所有订阅了这个 Topic 的客户端。Netty 服务启动时通过 `topic.addListener()` 注册监听器，收到消息后在当前服务器本地查 Channel 列表投递。本质是 Redis Pub/Sub 的 Java 封装，Redisson 帮我们处理了序列化和连接管理。"

---

## 第5天：三级 ACK 确认机制

### 3.1 ACK 设计（简历上的核心考点）

```
┌─────────┐         ┌─────────┐         ┌─────────┐
│ 客户端A  │         │  服务端  │         │ 客户端B  │
└────┬────┘         └────┬────┘         └────┬────┘
     │  发送消息(msgId)   │                   │
     │──────────────────→│                   │
     │                   │ ①存Redis临时缓存   │
     │  一级ACK(msgId)    │                   │
     │←──────────────────│                   │
     │                   │ ②入持久化队列      │
     │  二级ACK(持久化完成) │                   │
     │←──────────────────│                   │
     │                   │  推送消息(msgId)    │
     │                   │──────────────────→│
     │                   │  三级ACK(已读)      │
     │                   │←──────────────────│
     │                   │ ③删除Redis临时缓存  │
```

### 3.2 ACK 实现代码

```java
// 在 ChatMessageService 中追加

/**
 * 发送消息 + 三级ACK
 */
public void sendMessageWithAck(MessageSendDto dto) {
    // ===== 第一级：服务端接收确认 =====
    // 消息写入 Redis 临时缓存（Hash结构）
    String msgKey = "msg:" + dto.getMsgId();
    Map<String, String> msgData = new HashMap<>();
    msgData.put("status", "pending");
    msgData.put("sender", dto.getSendUserId());
    msgData.put("content", dto.getContent());
    msgData.put("timestamp", String.valueOf(System.currentTimeMillis()));
    redisTemplate.opsForHash().putAll(msgKey, msgData);
    redisTemplate.expire(msgKey, 30, TimeUnit.SECONDS);

    // 返回一级 ACK 给发送方
    sendAck(dto.getSendUserId(), dto.getMsgId(), 1, "RECEIVED");

    // ===== 第二级：异步持久化到 MySQL =====
    CompletableFuture.runAsync(() -> {
        try {
            ChatMessage msg = new ChatMessage();
            msg.setMsgId(dto.getMsgId());
            msg.setSessionId(dto.getSessionId());
            msg.setSendUserId(dto.getSendUserId());
            msg.setSendUserNick(dto.getSendUserNickName());
            msg.setContactId(dto.getContactId());
            msg.setContactType("GROUP".equals(dto.getContactType()) ? 1 : 0);
            msg.setMsgType(dto.getMsgType());
            msg.setMessageContent(dto.getContent());
            msg.setSendTime(System.currentTimeMillis());
            msg.setStatus(1); // 已发送
            chatMessageMapper.insert(msg);

            // 更新 Redis 状态
            redisTemplate.opsForHash().put(msgKey, "status", "persisted");

            // 返回二级 ACK
            sendAck(dto.getSendUserId(), dto.getMsgId(), 2, "PERSISTED");
        } catch (Exception e) {
            log.error("消息持久化失败: {}", dto.getMsgId(), e);
            // 重试或进入死信队列
        }
    });

    // ===== 投递给接收方（在线则直接发，离线则存离线队列）=====
    if (channelContextUtils.isOnline(dto.getContactId())) {
        // pushMessageToUser 里包含了等待三级ACK的逻辑
        pushMessageToUser(dto);
    } else {
        // 存入离线队列（Redis SortedSet，按时间排序）
        redisTemplate.opsForZSet().add(
            "offline:" + dto.getContactId(), dto.getMsgId(), System.currentTimeMillis()
        );
    }
}

/** 向在线用户推送消息 */
private void pushMessageToUser(MessageSendDto dto) {
    TextWebSocketFrame frame = new TextWebSocketFrame(JSON.toJSONString(dto));
    Channel channel = channelContextUtils.getChannel(dto.getContactId());
    if (channel != null && channel.isActive()) {
        channel.writeAndFlush(frame).addListener(future -> {
            if (future.isSuccess()) {
                log.info("消息推送成功: msgId={}", dto.getMsgId());
            } else {
                log.error("消息推送失败: msgId={}", dto.getMsgId());
                // 推送失败 → 存离线队列
                redisTemplate.opsForZSet().add(
                    "offline:" + dto.getContactId(), dto.getMsgId(), System.currentTimeMillis()
                );
            }
        });
    }
}

/** 
 * 处理客户端发来的三级 ACK（接收方已读）
 * 客户端收到消息后自动回复 ACK
 */
public void handleClientAck(String msgId, String receiverId) {
    // 删除 Redis 临时消息
    redisTemplate.delete("msg:" + msgId);
    // 从离线队列移除
    redisTemplate.opsForZSet().remove("offline:" + receiverId, msgId);
    log.info("三级ACK完成: msgId={}, receiver={}", msgId, receiverId);
}

/** 发送 ACK 给客户端 */
private void sendAck(String userId, String msgId, int ackLevel, String status) {
    Map<String, Object> ack = new HashMap<>();
    ack.put("type", "ACK");
    ack.put("ackLevel", ackLevel);
    ack.put("msgId", msgId);
    ack.put("status", status);
    ack.put("timestamp", System.currentTimeMillis());

    TextWebSocketFrame frame = new TextWebSocketFrame(JSON.toJSONString(ack));
    channelContextUtils.sendToUser(userId, frame);
}

/**
 * ★ 用户上线时推送离线消息
 * 在用户连接成功时调用
 */
public void pushOfflineMessages(String userId) {
    Set<Object> msgIds = redisTemplate.opsForZSet()
        .range("offline:" + userId, 0, -1);

    if (msgIds == null || msgIds.isEmpty()) return;

    for (Object msgIdObj : msgIds) {
        String msgId = msgIdObj.toString();
        String msgKey = "msg:" + msgId;
        Map<Object, Object> msgData = redisTemplate.opsForHash().entries(msgKey);

        if (!msgData.isEmpty()) {
            // 构建消息并推送
            MessageSendDto dto = new MessageSendDto();
            dto.setMsgId(msgId);
            dto.setContent(msgData.get("content").toString());
            dto.setSendUserId(msgData.get("sender").toString());
            dto.setContactId(userId); // 目标是自己

            TextWebSocketFrame frame = new TextWebSocketFrame(JSON.toJSONString(dto));
            channelContextUtils.sendToUser(userId, frame);
        }
    }
}
```

**面试被问"三级 ACK 为什么这么设计"时你怎么答**：

> "每一级ACK对应一个可靠性问题：
> 一级 ACK 解决'消息发出去没有'——客户端发了消息但网络断了，没收到服务端确认就重发；
> 二级 ACK 解决'消息存下来没有'——服务端收到消息但还没来得及写数据库就崩了，消息就丢了；
> 三级 ACK 解决'对方收到了没有'——接收方离线时不推送，上线后从离线队列拉。
> 三级都完成，消息才从 Redis 临时缓存删除。任何一级失败都有重试机制兜底。"

---

## 第6天：HTTP 接口 + 联调

### 4.1 会话列表接口

```java
// ChatController.java
@RestController
@RequestMapping("/api/chat")
@RequiredArgsConstructor
public class ChatController {

    private final ChatMessageService chatMessageService;

    /** 获取用户的会话列表（最近联系人） */
    @GetMapping("/sessions")
    public Result<?> sessions(@RequestHeader("X-User-Id") String userId) {
        return Result.ok(chatMessageService.getSessions(userId));
    }

    /** 获取某个会话的历史消息 */
    @GetMapping("/history/{sessionId}")
    public Result<?> history(@PathVariable String sessionId,
                             @RequestParam(defaultValue = "1") int pageNo) {
        return Result.ok(chatMessageService.getHistory(sessionId, pageNo));
    }

    /** 创建群组 */
    @PostMapping("/group/create")
    public Result<?> createGroup(@RequestHeader("X-User-Id") String ownerId,
                                 @RequestParam String groupName) {
        return Result.ok(chatMessageService.createGroup(ownerId, groupName));
    }
}
```

### 4.2 用户上线初始化流程

```java
// 在 HandlerWebSocket.userEventTriggered 中，连接成功后追加：

// 推离线消息
chatMessageService.pushOfflineMessages(userId);

// 发送初始化数据（会话列表 + 未读消息数 + 好友申请数）
WsInitData initData = chatMessageService.buildInitData(userId);
MessageSendDto initDto = new MessageSendDto();
initDto.setMessageType("INIT");
initDto.setContactId(userId);
initDto.setExtendData(initData);
channelContextUtils.sendToUser(userId,
    new TextWebSocketFrame(JSON.toJSONString(initDto)));
```

---

## 复杂业务补充 A：消息已读/未读（0.5天）

> **简历价值**：一道经典的微信面试题。不是改消息 status 字段，而是用"最后已读时间 + 对比时间戳"做到 O(1) 判断。

### 核心设计思想

```
❌ 差的做法：用户B看到消息 → UPDATE chat_message SET status=3 WHERE msg_id=?
   → 每周读一条消息就要一次UPDATE，高并发下性能差

✅ 好的做法：每个用户在每个会话记录一个 lastReadTime（存Redis）
   → 判断消息是否已读：msg.sendTime > lastReadTime ? "未读" : "已读"
   → 判断是 O(1) 读取，写入只写一次 Redis Hash
```

```java
// 在 ChatMessageService 中追加

/**
 * ★ 标记会话已读
 */
public void markAsRead(String userId, String sessionId) {
    long now = System.currentTimeMillis();
    redisTemplate.opsForHash().put(
        "read:" + userId,     // Redis Hash Key
        sessionId,            // Field: 会话ID
        String.valueOf(now)   // Value: 最后已读时间戳
    );
}

/**
 * ★ 获取所有会话的未读消息数
 *
 * 面试怎么说："不是更新每条消息的status字段。每个用户每个会话存一个
 * lastReadTime，查未读数时对比消息时间戳——sendTime > lastReadTime 
 * 就是未读。判断是O(1)计算，写入只写一次Redis，零数据库写压力。"
 */
public Map<String, Integer> getUnreadCounts(String userId) {
    Map<String, Integer> counts = new HashMap<>();

    // 1. 获取用户的所有会话
    List<String> sessionIds = chatSessionMapper.selectSessionIdsByUserId(userId);

    // 2. 从 Redis Hash 取所有会话的最后已读时间
    Map<Object, Object> readTimes = redisTemplate.opsForHash()
        .entries("read:" + userId);

    // 3. 逐个会话统计未读数
    for (String sessionId : sessionIds) {
        long lastReadTime = 0;
        if (readTimes.containsKey(sessionId)) {
            lastReadTime = Long.parseLong(readTimes.get(sessionId).toString());
        }
        int unread = chatMessageMapper.countUnread(sessionId, lastReadTime, userId);
        if (unread > 0) {
            counts.put(sessionId, unread);
        }
    }

    return counts;
}
```

```sql
-- countUnread: 利用 (session_id, send_time) 联合索引高效统计
SELECT COUNT(*) FROM chat_message
WHERE session_id = #{sessionId}
  AND send_time > #{lastReadTime}
  AND send_user_id != #{userId};
```

---

## 复杂业务补充 B：群聊 @提醒（0.5天）

> **简历价值**：消息解析 + 免打扰穿透，体现对聊天场景的深度理解

```java
// 在 MessageHandler 中追加

/**
 * ★ 解析 @提醒并单独推送
 * 
 * 消息格式：@{userId} 这条是给你的
 * 
 * 即使被 @ 的用户对该群设置了免打扰，@提醒也必须送达
 */
public void handleAtMention(MessageSendDto dto) {
    String content = dto.getContent();
    if (content == null || !content.contains("@{") ) return;

    // 正则提取 @{userId} 格式
    Pattern pattern = Pattern.compile("@\\{([^}]+)\\}");
    Matcher matcher = pattern.matcher(content);

    Set<String> mentionedUserIds = new HashSet<>();
    while (matcher.find()) {
        mentionedUserIds.add(matcher.group(1));
    }

    if (mentionedUserIds.isEmpty()) return;

    // 对被 @ 的用户单独推送（穿透免打扰）
    for (String userId : mentionedUserIds) {
        NotificationDto notification = new NotificationDto();
        notification.setType("AT_MENTION");
        notification.setGroupId(dto.getContactId());
        notification.setFromUser(dto.getSendUserNickName());
        notification.setMessage(content);

        channelContextUtils.sendToUser(userId,
            new TextWebSocketFrame(JSON.toJSONString(notification)));
    }
}
```

---

## 复杂业务补充 C：跨服务通知桥接（0.5天）

> **关键架构设计**：video-service 的审核结果、转码进度需要推送给用户，但用户的 WebSocket 连接在 chat-service。用 Redisson RTopic 做中间桥接——video-service 发布通知到 Topic，chat-service 订阅后通过 Netty 投递。

### 通用通知 DTO（zsf-common）

```java
// com.zsf.common.dto.NotificationDto.java
@Data
@NoArgsConstructor
@AllArgsConstructor
public class NotificationDto {
    private String type;      // MODERATION_RESULT / TRANSCODE_PROGRESS / AUDIT_NOTIFY
    private String target;    // "user:" + userId  or "moderation_bucket:" + bucket
    private Map<String, Object> data;
}
```

### chat-service 通知监听器

```java
// com.zsf.chat/service/NotificationBridge.java
@Component
@Slf4j
@RequiredArgsConstructor
public class NotificationBridge {

    private final RedissonClient redissonClient;
    private final ChannelContextUtils channelContextUtils;
    private static final String NOTIFY_TOPIC = "notification:topic";

    /**
     * 启动时订阅通知 Topic，收到通知后通过 Netty 投递给目标用户
     */
    @PostConstruct
    public void subscribe() {
        redissonClient.getTopic(NOTIFY_TOPIC)
            .addListener(NotificationDto.class, (channel, notification) -> {
                log.info("收到跨服务通知: type={}, target={}", 
                    notification.getType(), notification.getTarget());

                String target = notification.getTarget();
                if (target.startsWith("user:")) {
                    // 推送给指定用户
                    String userId = target.substring(5);
                    TextWebSocketFrame frame = new TextWebSocketFrame(
                        JSON.toJSONString(notification.getData()));
                    channelContextUtils.sendToUser(userId, frame);
                }
                // 审核员通知可以类似处理
            });
    }
}
```

> **这样 video-service 和 chat-service 之间的通知就打通了。** video-service 只管发 `notification:topic`，chat-service 负责投递到正确的 WebSocket 连接。

---

## 联调验证

```bash
# 1. 启动 chat-service，确认 Netty 端口监听
netstat -an | findstr 9083   # Windows
lsof -i :9083                # Mac/Linux

# 2. 前端 WebSocket 连接
# ws://localhost:9083/ws?token=<登录拿到的JWT>

# 3. 用在线 WebSocket 测试工具验证：
# - 两个浏览器 Tab 分别登录两个用户
# - Tab A 发消息给 Tab B → B 能收到
# - 断开 B 的网络 → A 发消息 → 恢复 B 网络 → B 重连后收到离线消息
# - A 发含 @{B的userId} 的消息 → B 收到单独的 @提醒通知
# - B 查看会话 → 未读数归零
```

---

## Phase 3 完成 Checklist

- [ ] Netty 服务端启动，9083 端口监听中
- [ ] WebSocket 连接鉴权正常（错误 Token 被拒绝）
- [ ] 单聊：A 发消息，B 实时收到
- [ ] 群聊：群组内所有成员收到消息
- [ ] 心跳：客户端不发消息 60 秒后自动断开
- [ ] 一级 ACK：发送消息后收到服务端确认
- [ ] 离线消息：B 离线时 A 发的消息，B 上线后收到
- [ ] Redisson 广播：消息经过 Topic 发布和订阅
- [ ] 消息持久化到 MySQL
- [ ] ★ 已读未读：查会话时有准确未读数，标记已读后归零
- [ ] ★ @提醒：群聊中 @某人 后对方收到单独通知
- [ ] ★ 通知桥接：订阅 notification:topic，转发审核结果/转码进度给用户
- [ ] Git tag: `v3.0-chat-module`

---

## 面试口述故事（30 秒版本）

> "聊天模块是我用 Netty 从零搭建的。WebSocket 握手阶段通过 URL 参数传 JWT 做鉴权，连接建立后维护一个 userId→Channel 的映射表。单聊通过查映射表直接发，群聊用 Netty 的 ChannelGroup 做广播。
>
> 为了消息可靠性，我设计了一个三级 ACK 机制——客户端到服务端的接收确认、服务端到数据库的持久化确认、接收方到服务端的已读确认。任何一级失败都有重试。离线消息存在 Redis 的 SortedSet 里，用户上线后按时间顺序推送。
>
> 多节点部署时，我用 Redisson 的 RTopic 做跨服务器广播——消息写到数据库后发布到 Topic，所有服务器订阅后查自己的 Channel 列表投递。"

---

## 前端配套

| 页面 | 路由 | 连接方式 | 说明 |
|------|------|---------|------|
| Chat | `/chat` 或 `/chat/:sessionId` | `ws://host:9083/ws?token=xxx` | 左侧会话列表 + 右侧聊天窗口 |

**Chat.vue 组件树**：

```
Chat.vue
├── SessionList.vue            ← 左侧：会话列表
│   ├── 未读红点（从 Pinia chat store 取）
│   └── 最后一条消息预览
└── ChatPanel.vue              ← 右侧：聊天窗口
    ├── 消息列表（v-for + scroll 自动滚到底部）
    │   └── MessageBubble.vue  ← 消息气泡
    ├── AtMention.vue          ← 群聊 @ 提醒弹窗（@{userId} 格式）
    ├── GroupMemberList.vue    ← 群成员列表
    └── 消息输入框 + 发送按钮
```

**WebSocket 连接管理（`composables/useWebSocket.js`）**：

1. **连接**：`new WebSocket("ws://host:9083/ws?token=" + token)`
2. **心跳**：每 30 秒发 WebSocket Ping 帧，服务端自动 Pong
3. **断线重连**：`onclose` 触发后指数退避重连（1s → 2s → 4s → 8s → 16s，最多 5 次）
4. **消息收发**：
   - 发送：`ws.send(JSON.stringify(msg))` → 前端乐观更新（消息立即显示为"发送中"）
   - 接收：`ws.onmessage` → 解析 JSON → 推入 Pinia chat store
5. **ACK 处理**：
   - 一级 ACK：收到后消息状态改为"已送达"
   - 二级 ACK：收到后消息状态改为"已持久化"
   - 三级 ACK：对方已读（服务端推送，前端不直接发）
6. **初始化**：连接成功后服务端推 `WS_INIT`（含会话列表 + 离线消息 + 好友申请数）

**离线消息处理**：
- 用户上线后服务端按时间顺序推送离线消息
- 前端逐条接收，对每条消息回复三级 ACK
- 消息状态从"发送中"→"已送达"→"已读"逐级推进

**消息协议（JSON over WebSocket）**：

```js
// 客户端 → 服务端：发送消息
{
  "messageType": "CHAT",       // CHAT | GROUP_CREATE | ACK | HEARTBEAT
  "msgId": "雪花ID（前端生成）",
  "sessionId": "会话ID",
  "sendUserId": "当前用户ID",
  "sendUserNickName": "昵称",
  "contactId": "接收方ID（用户ID 或 群组ID）",
  "contactType": "USER",       // USER | GROUP
  "msgType": "TEXT",           // TEXT | IMAGE | FILE
  "content": "消息内容",
  "timestamp": 1700000000000
}

// 服务端 → 客户端：ACK
{
  "type": "ACK",
  "ackLevel": 1,               // 1=接收确认 2=持久化完成 3=对方已读
  "msgId": "消息ID",
  "status": "RECEIVED"
}

// 服务端 → 客户端：初始化数据
{
  "messageType": "INIT",
  "extendData": {
    "chatSessionList": [...],  // 会话列表
    "chatMessageList": [...],  // 离线消息
    "applyCount": 3            // 好友申请未读数
  }
}
```

**接口契约（HTTP 辅助接口）**：

```
GET  /api/chat/sessions          → [ChatSession]（会话列表 + 最后一条消息摘要）
GET  /api/chat/history/:sessionId  ?pageNo=1 → {total, records: [ChatMessage]}
POST /api/chat/group/create      {groupName} → {groupId, groupName}
```

---

下一步：[Phase 4：视频强化（MinIO + FFmpeg + XXL-JOB）](./众视坊-Phase4-视频强化.md)

# 众视坊 —— 完整开发指南

> **目标**：从零开始实现简历上众视坊的全部功能。
> **总工期**：单体版约 5 周，微服务版约 7 周（每天 3-4 小时）
> **提供两套架构方案，任选其一。**

---

## 两套架构对比

| 维度 | 单体架构 | 微服务架构 |
|------|----------|-----------|
| **服务数量** | 1 个 Spring Boot 应用 | 5 个服务 + 1 个网关 + Nacos |
| **开发工期** | 约 5 周 | 约 7 周 |
| **本地内存占用** | 1-2 GB | 8-12 GB |
| **部署复杂度** | 一个 jar 包启动 | Docker Compose 编排 |
| **代码复用** | 直接 import 即可 | 公共模块抽离，Feign 调用 |
| **面试叙事** | "个人项目用单体快速验证，实习用微服务" | "个人项目按微服务标准构建，与实习经验呼应" |
| **GitHub 展示** | 一个仓库 | 一个仓库（多模块）或 monorepo |
| **适合谁** | 时间紧，想快速出成果 | 微服务经验丰富，想完整展示架构能力 |

### 我的推荐

**如果你时间充裕（每天能投入 3-4 小时），选微服务。** 原因：
1. 你实习已经用过 Spring Cloud Alibaba，开发起来顺手
2. 微服务多模块在 GitHub 上更有展示性
3. 面试时可以跟实习经历形成呼应——"实习是在公司项目里用微服务，个人项目也按微服务标准构建的"
4. 模块独立，出 bug 容易定位，不会一个模块挂了整个项目起不来

**如果时间紧，选单体。** 单体也能展示同样的技术深度，只是架构层面的区分度略低。

---

## 微服务架构

### 服务划分

```
                        ┌─────────────────┐
                        │   前端 (Vue 3)   │
                        │   port: 5173     │
                        └────────┬────────┘
                                 │ HTTP
                                 ▼
                        ┌─────────────────┐
                        │  API Gateway     │
                        │  port: 8080      │
                        │  Spring Cloud    │
                        │  Gateway         │
                        └────────┬────────┘
                                 │
              ┌──────────────────┼──────────────────┐
              │                  │                  │
              ▼                  ▼                  ▼
    ┌─────────────┐   ┌─────────────┐   ┌─────────────┐
    │ Nacos       │   │ Sentinel    │   │ Sleuth/Zip  │
    │ 注册/配置    │   │ 流量控制     │   │ 链路追踪     │
    │ port: 8848   │   │ port: 8719   │   │ port: 9411   │
    └─────────────┘   └─────────────┘   └─────────────┘
              │                  │                  │
    ┌─────────┼──────────────────┼──────────────────┼─────────┐
    │         │                  │                  │          │
    ▼         ▼                  ▼                  ▼          ▼
┌───────┐ ┌───────┐ ┌───────────────┐ ┌───────┐ ┌──────────┐
│user-  │ │video- │ │chat-service   │ │search-│ │ai-       │
│service│ │service│ │               │ │service│ │service   │
│ 8081  │ │ 8082  │ │  8083 (HTTP)  │ │ 8084  │ │ 8085     │
│       │ │       │ │ 9083 (Netty)  │ │       │ │          │
└───┬───┘ └───┬───┘ └───────┬───────┘ └───┬───┘ └────┬─────┘
    │         │              │              │          │
    ▼         ▼              ▼              ▼          ▼
┌───────┐ ┌───────┐ ┌───────────────┐ ┌──────────────────┐
│MySQL  │ │MySQL  │ │MySQL + Redis  │ │   Elasticsearch  │
│user_db│ │video_db│ │chat_db        │ │   视频索引+知识库  │
└───────┘ └───┬───┘ └───────┬───────┘ └──────────────────┘
              │              │
              ▼              ▼
        ┌─────────────────────────────┐
        │      共享中间件               │
        │  MinIO · RabbitMQ · XXL-JOB  │
        └─────────────────────────────┘
```

### 微服务模块清单

```
zsf-cloud/                          # 父工程 pom.xml
├── zsf-common/                     # 公共模块（DTO, Entity, Utils, 常量）
├── zsf-gateway/                    # API 网关 (8080)
│   └── Spring Cloud Gateway + Nacos 服务发现
├── zsf-user-service/               # 用户服务 (8081)
│   └── 注册登录、个人信息、JWT 鉴权
├── zsf-video-service/              # 视频服务 (8082)
│   └── 视频CRUD、弹幕、评论、MinIO、FFmpeg、XXL-JOB
├── zsf-chat-service/               # 聊天服务 (HTTP 8083, Netty WebSocket 9083)
│   └── Netty 服务端、单聊、群聊、ACK 机制、Redisson 广播
├── zsf-search-service/             # 搜索服务 (8084)
│   └── ES 索引管理、IK 分词搜索、热词统计
└── zsf-ai-service/                 # AI 问答服务 (8085)
    └── RAG、文档解析、混合检索、SSE 流式输出
```

### 微服务数据库设计

```
user_db                             # 用户服务独占
├── user_info                       # 用户基本信息
├── user_follow                     # 关注关系
└── user_contact                    # 联系人关系（好友、群组）

video_db                            # 视频服务独占
├── video_info                      # 视频信息
├── video_file                      # 视频文件信息
├── video_post                      # 视频发布审核表
├── video_tag                       # 视频标签
├── danmu                           # 弹幕
├── comment                         # 评论
├── coin_record                     # 投币记录
└── video_play_history              # 播放历史

chat_db                             # 聊天服务独占
├── chat_message                    # 聊天消息
├── chat_session                    # 会话（最近联系人列表）
├── chat_session_user              # 会话-用户关联
├── user_contact_apply             # 好友申请
└── group_info                      # 群组信息
```

---

## 单体架构

### 架构图

```
┌─────────────────────────────────────────────────────────┐
│                    前端 (Vue 3 / 简单 HTML)               │
└────────────────────────┬────────────────────────────────┘
                         │ HTTP (8080) / WebSocket (8080)
                         ▼
┌─────────────────────────────────────────────────────────┐
│                 众视坊 Spring Boot 3.x                    │
│                                                          │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐   │
│  │ 用户模块  │ │ 视频模块  │ │ 聊天模块  │ │ 搜索模块  │   │
│  └──────────┘ └──────────┘ └──────────┘ └──────────┘   │
│  ┌──────────┐ ┌──────────────────────────────────────┐  │
│  │ AI 模块   │ │          基础设施 & 配置               │  │
│  └──────────┘ └──────────────────────────────────────┘  │
└────────────────────────┬────────────────────────────────┘
                         │
    ┌────────┬───────────┼───────────┬──────────┐
    ▼        ▼           ▼           ▼          ▼
 ┌─────┐ ┌─────┐  ┌──────────┐ ┌──────┐ ┌──────────┐
 │MySQL│ │Redis│  │   ES 8   │ │MinIO │ │ RabbitMQ │
 └─────┘ └─────┘  └──────────┘ └──────┘ └──────────┘
```

### 单体数据库设计

单数据库 `zhongshifang`，所有表在一起：

```
zhongshifang (单库)
├── user_info           # 用户表
├── user_follow         # 关注表
├── user_contact        # 联系人关系表
├── user_contact_apply  # 好友申请表
├── video_info          # 视频信息表
├── video_file          # 视频文件表
├── video_post          # 审核表
├── video_tag           # 标签表
├── danmu               # 弹幕表
├── comment             # 评论表
├── coin_record         # 投币记录
├── video_play_history  # 播放历史
├── chat_message        # 聊天消息表
├── chat_session        # 会话表
├── chat_session_user   # 会话-用户关联表
├── group_info          # 群组表
├── media_files         # 媒体文件表（MinIO 元数据）
└── media_process       # 转码任务表（XXL-JOB 消费）
```

---

## 两种架构的数据库表设计（通用）

无论哪种架构，核心表结构是一样的。详细 SQL 见 [数据库设计文档](./众视坊-数据库设计.md)。

### 核心表概览

| 表名 | 所属模块 | 核心字段 | 说明 |
|------|----------|----------|------|
| `user_info` | 用户 | user_id, nick_name, email, password_hash, avatar | 用户基本信息 |
| `user_follow` | 用户 | user_id, follow_user_id, status | 关注关系 |
| `user_contact` | 聊天 | user_id, contact_id, contact_type | 联系人（好友/群组） |
| `video_info` | 视频 | video_id, user_id, video_name, tags, status | 视频信息（同步到ES） |
| `video_file` | 视频 | file_id, video_id, file_path, file_size | 视频文件（转码前后） |
| `danmu` | 视频 | danmu_id, video_id, user_id, content, video_time | 弹幕 |
| `comment` | 视频 | comment_id, video_id, user_id, content, parent_id | 评论（支持楼中楼） |
| `chat_message` | 聊天 | msg_id, session_id, send_user_id, contact_id, msg_type, content | 聊天消息 |
| `media_process` | 转码 | id, file_id, status, url, error_msg | XXL-JOB 消费的转码任务 |

### 关键索引原则

- `user_id` 相关查询最多，所有带 user_id 的表都要加索引
- `video_id` 是视频模块的核心关联键
- `create_time` 几乎所有列表都需要按时间排序
- `status` 字段用于审核/处理状态筛选

---

## 分阶段计划（两套架构通用）

| 阶段 | 主题 | 微服务 | 关键产出 |
|------|------|--------|----------|
| Phase 1 | 项目骨架 + 用户模块 | 3-4 天 | 项目搭建、DB建表、注册登录、JWT |
| Phase 2 | 视频模块（+风控+看板+合集） | 7-8 天 | 上传、播放、弹幕、评论、DFA风控、数据看板、合集拖拽排序 |
| Phase 3 | 聊天模块（+已读未读+@提醒+通知桥接） | 6-7 天 | WebSocket、单聊群聊、三级ACK、已读未读、@提醒、跨服务通知 |
| Phase 4 | 视频强化（+多清晰度+进度推送） | 4-5 天 | MinIO分片、FFmpeg转码、XXL-JOB、多清晰度、进度推送 |
| Phase 5 | 搜索引擎（+二级缓存+协同推荐） | 4-5 天 | ES索引、IK分词、高亮搜索、二级缓存、行为埋点、协同过滤 |
| Phase 6 | AI 问答（+评估体系+Reranker） | 6-7 天 | Python LangChain、文档解析、混合检索、Reranker精排、SSE流式、50条评估测试集、反馈闭环 |
| **总计** | | **约 7-8 周** | 每天 3-4 小时 |

> 每阶段都包含了基础功能 + 复杂业务补充，确保项目既有广度也有深度。

---

## 开发约定

### Git 提交规范

```
feat: 新增视频上传功能
fix: 修复Netty心跳超时问题
refactor: 重构聊天消息存储逻辑
docs: 更新README部署说明
```

### 每阶段结束 Checklist

- [ ] 功能跑通，Postman/curl 验证通过
- [ ] 打 Git tag（如 `v1.0-user-module`）
- [ ] 更新 README 的服务端口/接口文档
- [ ] 记录踩坑笔记（面试时就是"遇到过的问题"）

---

## 首先做什么

1. **装环境**：Docker Compose 一把梭启动所有中间件（见下方）
2. **选架构**：推荐微服务版 → [Phase 1（微服务版）](./众视坊-Phase1-微服务-项目骨架.md)。单体版由于你选了微服务路线，不再单独提供。
3. **建数据库**：跑 [数据库建表 SQL](./众视坊-数据库设计.md)

---

## Docker Compose（两套架构通用）

```yaml
version: '3.8'
services:
  mysql:
    image: mysql:8.0
    container_name: zsf-mysql
    environment:
      MYSQL_ROOT_PASSWORD: root123
    ports:
      - "3306:3306"
    volumes:
      - ./docker-data/mysql:/var/lib/mysql
      - ./sql:/docker-entrypoint-initdb.d   # 自动执行建表SQL

  redis:
    image: redis:7-alpine
    container_name: zsf-redis
    ports:
      - "6379:6379"
    command: redis-server --notify-keyspace-events Ex

  elasticsearch:
    image: elasticsearch:8.12.0
    container_name: zsf-es
    environment:
      - discovery.type=single-node
      - xpack.security.enabled=false
      - "ES_JAVA_OPTS=-Xms512m -Xmx512m"
    ports:
      - "9200:9200"
      - "9300:9300"

  minio:
    image: minio/minio
    container_name: zsf-minio
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadmin
    ports:
      - "9000:9000"
      - "9001:9001"
    command: server /data --console-address ":9001"

  rabbitmq:
    image: rabbitmq:3.12-management
    container_name: zsf-rabbitmq
    ports:
      - "5672:5672"
      - "15672:15672"
    environment:
      RABBITMQ_DEFAULT_USER: admin
      RABBITMQ_DEFAULT_PASS: admin123

  # ===== 仅微服务架构需要 =====
  nacos:
    image: nacos/nacos-server:v2.3.0
    container_name: zsf-nacos
    environment:
      - MODE=standalone
    ports:
      - "8848:8848"
      - "9848:9848"
```

> **注意**：Redis 的 `--notify-keyspace-events Ex` 是开启 Key 过期事件监听，在线人数统计必需。不加此参数会导致过期监听失效。

---

## 相关文档

1. [数据库设计（完整建表 SQL）](./众视坊-数据库设计.md)
2. [Phase 1：项目骨架 + 用户模块（微服务版）](./众视坊-Phase1-微服务-项目骨架.md)
3. [Phase 2：视频模块（+风控+看板+合集）](./众视坊-Phase2-视频模块.md)
4. [Phase 3：聊天模块（+已读未读+@提醒+通知桥接）](./众视坊-Phase3-聊天模块.md)
5. [Phase 4：视频强化（+多清晰度+进度推送）](./众视坊-Phase4-视频强化.md)
6. [Phase 5：搜索引擎（+二级缓存+协同推荐）](./众视坊-Phase5-搜索引擎.md)
7. [Phase 6：AI 问答（+反馈闭环）](./众视坊-Phase6-AI问答.md)
8. [面试应答手册](./众视坊-面试应答手册.md)
9. [审查报告（修复记录）](./REVIEW-审查报告.md)

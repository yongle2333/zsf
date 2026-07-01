# CLAUDE.md

## 📋 项目概述

- 项目名：众视坊（ZSF — 视频在线播放与智能问答平台）
- 类型：Java 微服务 + Python AI 侧车 + Vue 3 前端，从零搭建
- 技术栈：Spring Boot 3.2 / Spring Cloud 2023.0.0 / Spring Cloud Alibaba 2023.0.1.0 / Netty 4.1 / MyBatis-Plus 3.5 / Redisson 3.27 / Elasticsearch 8.15 / MinIO / RabbitMQ / XXL-JOB / Redis / Python FastAPI + LangChain / Vue 3 + Vite + Element Plus + DPlayer
- 开发模式：分 6 个 Phase 依次推进，每个 Phase 对应一份规格文档
- 中间件：Docker Compose 一键启动，端口和凭证见 `众视坊-开发指南-README.md`

### 规格文档索引

| 文档 | 用途 |
|------|------|
| `众视坊-开发指南-README.md` | 架构总览、两套方案对比、Docker Compose、阶段计划 |
| `众视坊-Phase1-微服务-项目骨架.md` | 父工程、公共模块、Gateway、用户服务、JWT、关注 |
| `众视坊-Phase2-视频模块.md` | 视频发布审核、M3U8播放、弹幕、评论、投币、风控、合集 |
| `众视坊-Phase3-聊天模块.md` | Netty WebSocket、单聊群聊、三级ACK、Redisson广播、通知桥接 |
| `众视坊-Phase4-视频强化.md` | MinIO分片、FFmpeg转码、XXL-JOB双重锁、多清晰度 |
| `众视坊-Phase5-搜索引擎.md` | ES索引、IK分词、高亮搜索、二级缓存、协同过滤推荐 |
| `众视坊-Phase6-AI问答.md` | Python侧车、LangChain RAG、混合检索、Reranker、评估体系 |
| `众视坊-数据库设计.md` | 完整建表 SQL（微服务分库 + 单体单库） |
| `众视坊-前端架构.md` | Vue3技术选型、目录结构、路由表、组件树、接口速查 |
| `众视坊-项目描述.md` | 简历用项目描述 |
| `众视坊-面试应答手册.md` | 30个常见面试问题及回答 |
| `REVIEW-审查报告.md` | 文档审查记录和修复历史 |

---

## 🧠 Superpowers 技能触发规则（必须遵守）

### 触发优先级（数字越小越高，同时命中多条时取优先级最高的）

| 优先级 | 触发条件（可验证） | 调用的 Skill |
|--------|-------------------|-------------|
| 1 | 遇到任何 bug、测试失败、异常行为 | `superpowers:systematic-debugging` |
| 2 | 需要设计新功能、组件、架构；讨论"怎么实现"；选择技术方案 | `superpowers:brainstorming` |
| 3 | 规格/设计已确认，准备开始写代码 | `superpowers:writing-plans` |
| 4 | 需要隔离的 workspace（开始新 Phase 或大功能前） | `superpowers:using-git-worktrees` |
| 5 | 即将开始写任何功能或 bugfix 的实现代码 | `superpowers:test-driven-development` |
| 6 | 实现计划已写好，准备动手写代码 | `superpowers:subagent-driven-development` |
| 7 | 有 2 个以上互不依赖的独立任务 | `superpowers:dispatching-parallel-agents` |
| 8 | 准备声称"完成了""修复了""通过了" | `superpowers:verification-before-completion` |
| 9 | Phase 或重要功能完成，准备合入 | `superpowers:requesting-code-review` |
| 10 | 收到 code review 反馈 | `superpowers:receiving-code-review` |
| 11 | 实现完成、测试通过，准备合入主分支 | `superpowers:finishing-a-development-branch` |

### 自检门（验证是否遵守）

**每次回复的第一句必须包含 Skill 触发标记**，格式：

```
[Skill: <skill-name>] 原因：<一句话说明为什么触发>
```

示例：
- `[Skill: brainstorming] 原因：用户请求设计评论楼的数据库结构。`
- `[Skill: test-driven-development] 原因：Phase 2 规格已确认，开始写弹幕接口。`
- `[Skill: verification-before-completion] 原因：Phase 3 聊天模块所有接口已写完。`

**如果回复的第一行没有 `[Skill: xxx]` 标记 → 视为违例**，技能触发规则未被遵守。

### 违例后果

匹配触发条件但未调用 Skill、或回复首行无 Skill 标记的 → 该次行动的产出视为无效，必须：
1. 撤销该次行动的改动（代码/文件操作回退）
2. 重新从 Skill 入口走完整流程
3. 在踩坑笔记中记录本次违例（用于改进 CLAUDE.md）

### 应急逃生门

当你判断**严格遵守某条规则会导致数据丢失、系统不可用或其他严重后果**时：
1. 停下来
2. 说明你面临的具体冲突（哪条规则 vs 什么后果）
3. 等待确认后再决定遵守或豁免


---

## 🔴 绝对红线（违反即重来）

1. **代码必须对齐 Phase 规格文档** — 接口路径、实体字段、Service 方法签名必须与对应 `众视坊-PhaseX-xxx.md` 中定义的代码一致。规格文档没写的接口不得新增，规格文档定义了的不得删改。
2. **不得修改已完成 Phase 的数据库表结构** — 建表 SQL 在 `众视坊-数据库设计.md`。新 Phase 允许新增表或 `ALTER TABLE ADD COLUMN`，但已有字段的类型/索引/约束不得删改。
3. **Phase 6 的 Java 端不得写 AI 逻辑** — Embedding 生成、向量检索、RRF 融合、LLM 调用全部由 `python-ai-engine`（FastAPI，5001）处理。`zsf-ai-service` 只负责：鉴权校验、MultipartFile 接收、`WebClient` 转发 Python、SSE 流透传。规格见 `众视坊-Phase6-AI问答.md`。
4. **不得引入 Phase 文档未列出的依赖** — 在对应 `众视坊-PhaseX-xxx.md` 中查看该 Phase 允许的 Maven/Python/npm 依赖。需要新依赖时，先说清楚用哪个包解决什么问题，确认后再加。
5. **跨服务通知必须走 Redisson RTopic `notification:topic`** — 不得用 STOMP、直接 WebSocket、HTTP 轮询做跨服务推送。通知桥接规格见 `众视坊-Phase3-聊天模块.md` 的"复杂业务补充 C"。

---

## 🟡 改动范围约束

- 一次只做一个 Phase，不把两个 Phase 的代码混在一起
- 每个 Phase 新增文件不超过 25 个（实体 + Mapper + Service + Controller + DTO + 配置）
- 不得重构已完成 Phase 的代码，除非当前 Phase 规格文档明确要求
- 觉得某处设计有问题 → 先说出来讨论，不直接改
- 改动前先列出要改的文件清单

---

## 🟢 技术约定

### Java 后端（`zsf-cloud/`）
- 统一响应体：`com.zsf.common.dto.Result<T>` — 成功 `Result.ok(data)`，失败 `Result.fail(msg)`。不得自定义返回格式
- ID 生成：`SnowflakeUtil.nextIdStr()`，不得用 UUID 或数据库自增
- ORM：MyBatis-Plus，不得手写 SQL（复杂查询走 Mapper XML）
- 服务注入：Lombok `@RequiredArgsConstructor`，实体/DTO 用 `@Data`
- 包名：`com.zsf.{模块名}`，如 `com.zsf.video`、`com.zsf.chat`
- 微服务分库：user_db / video_db / chat_db，各服务只连自己的库

### Python AI 侧车（`python-ai-engine/`）
- FastAPI + LangChain，端口 5001
- 文档入库、Embedding、混合检索、LLM 生成全部在 Python 侧
- Java 与 Python 通过 HTTP（localhost:5001）通信

### 前端（`zsf-frontend/`）
- Vue 3 Composition API + Vite + Element Plus
- 状态管理 Pinia，路由 Vue Router
- HTTP 请求 Axios（拦截器注入 JWT），WebSocket 原生 API
- 视频播放 DPlayer + hls.js

### 文档同步
- 改表结构 → 同步更新 `众视坊-数据库设计.md`
- 改接口/实体/Service → 同步更新对应 Phase 的规格文档
- 新增前端页面/组件 → 同步更新 `众视坊-前端架构.md` 的路由表和组件树

---

## 🚫 禁止行为清单

| 行为 | 状态 |
|------|------|
| 偏离 Phase 规格文档自行增删接口 | ❌ 禁止 |
| 修改已完成 Phase 的数据库表字段/索引 | ❌ 禁止 |
| Phase 6 Java 端写 Embedding/检索/LLM 逻辑 | ❌ 禁止 |
| 引入 Phase 文档未列出的 Maven/Python/npm 依赖 | ❌ 禁止 |
| 修改已完成 Phase 的代码 | ❌ 禁止 |
| 跨服务直接用 STOMP/WebSocket 推送（必须走 RTopic） | ❌ 禁止 |
| 自定义返回格式代替 `Result<T>` | ❌ 禁止 |
| 手写 SQL（复杂查询走 Mapper XML） | ❌ 禁止 |
| 删除文件 | ⚠️ 需先确认 |
| 匹配 Skill 触发条件但未调用 Skill 直接行动 | ❌ 禁止（产出视为无效） |

---

## 🧪 每个 Phase 提交前检查

- [ ] 本次 Phase 所有回复的首行均有 `[Skill: xxx]` 标记，无遗漏触发
- [ ] `mvn clean install` 通过（所有模块）
- [ ] 所有接口 Postman/curl 验证通过（对照 `众视坊-PhaseX-xxx.md` 的验证清单）
- [ ] 未引入 Phase 文档未列出的依赖
- [ ] 未修改已完成 Phase 的数据库表结构
- [ ] 未修改已完成 Phase 的代码
- [ ] 返回格式全部使用 `Result<T>`
- [ ] 打 Git tag `vX.0-<模块名>`
- [ ] 踩坑笔记已写入 `踩坑记录.md`，至少 1 条（每 Phase 至少 1 条，含日期 + 问题描述 + 解决方案）

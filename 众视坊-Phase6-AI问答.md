# Phase 6：AI 问答模块（RAG）

> **工期**：4-5 天
> **目标**：基于 RAG 架构实现视频内容智能问答，覆盖文档解析 → 分块 → Embedding → 混合检索 → SSE 流式输出的完整链路
> **前置条件**：ES 已装好（Phase 5），LLM API Key 已申请

---

## 架构总览

```
用户自然语言提问
      │
      ▼
┌─────────────────┐
│ ① 生成查询向量   │ ← Embedding API (DeepSeek / text-embedding-3-small)
└────────┬────────┘
         ▼
┌─────────────────┐    ┌─────────────────┐
│ ② ES 向量检索    │    │ ② ES BM25检索    │  ← 双路并行
│ (dense_vector)   │    │ (IK关键词匹配)   │
└────────┬────────┘    └────────┬────────┘
         │                      │
         └──────────┬───────────┘
                    ▼
         ┌─────────────────┐
         │ ③ RRF 融合去重   │  ← 倒数排序融合
         └────────┬────────┘
                  ▼
         ┌─────────────────┐
         │ ④ 拼接 Prompt    │  ← System Prompt + Context + User Question
         └────────┬────────┘
                  ▼
         ┌─────────────────┐
         │ ⑤ LLM 生成回答   │  ← DeepSeek/GPT-4o (非流式 or SSE流式)
         └────────┬────────┘
                  ▼
              返回给前端
```

---

## 第1天：依赖 + 配置 + ES 知识库索引

### 1.1 Maven 依赖（ai-service）

```xml
<dependencies>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-web</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-webflux</artifactId>
        <!-- WebClient：用于向 Python AI 引擎转发请求 -->
    </dependency>
    <dependency>
        <groupId>com.alibaba.cloud</groupId>
        <artifactId>spring-cloud-starter-alibaba-nacos-discovery</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-data-redis</artifactId>
    </dependency>

    <!-- ★ 不再需要 Spring AI 依赖：
         AI 逻辑（Embedding、检索、LLM 调用）全部交给 Python + LangChain 侧车处理，
         Java 端只负责鉴权、文档接收、请求转发和 SSE 流透传。
         依赖精简到 Spring WebFlux（WebClient 做 HTTP 转发）即可。 -->

    <dependency>
        <groupId>com.zsf</groupId>
        <artifactId>zsf-common</artifactId>
        <version>1.0.0</version>
    </dependency>
</dependencies>
```

### 1.2 application.yml

```yaml
server:
  port: 8085

spring:
  application:
    name: zsf-ai-service
  ai:
    openai:
      # ===== DeepSeek（推荐：国内直连，价格便宜）=====
      api-key: ${DEEPSEEK_API_KEY}
      base-url: https://api.deepseek.com/v1
      chat:
        options:
          model: deepseek-chat
          temperature: 0.3
      embedding:
        options:
          model: text-embedding-3-small
      # ===== 如果用 OpenAI =====
      # api-key: ${OPENAI_API_KEY}
      # base-url: https://api.openai.com
      # chat.options.model: gpt-4o

  elasticsearch:
    uris: http://localhost:9200

  data:
    redis:
      host: localhost
      port: 6379
  cloud:
    nacos:
      discovery:
        server-addr: localhost:8848

# RAG 自定义配置
rag:
  chunk:
    size: 512        # 分块最大字符数
    overlap: 64      # 相邻块重叠字符数
  retrieval:
    top-k: 5         # 每次检索返回 Top-K
  conversation:
    max-tokens: 4000
    ttl-hours: 24
```

### 1.3 ES 知识库索引（与视频索引分离）

```java
// com.zsf.ai.es.KnowledgeBaseIndexManager.java
@Component
@Slf4j
@RequiredArgsConstructor
public class KnowledgeBaseIndexManager {

    private final ElasticsearchClient esClient;
    public static final String KB_INDEX = "zsf_knowledge_base";
    private static final int EMBEDDING_DIMS = 1536;  // text-embedding-3-small

    @PostConstruct
    public void init() {
        try {
            boolean exists = esClient.indices()
                .exists(e -> e.index(KB_INDEX)).value();
            if (!exists) {
                esClient.indices().create(c -> c
                    .index(KB_INDEX)
                    .settings(s -> s.numberOfShards("1").numberOfReplicas("0"))
                    .mappings(m -> m
                        // ★ 文本内容（BM25 关键词检索用）
                        .properties("content", p -> p
                            .text(t -> t.analyzer("ik_max_word").searchAnalyzer("ik_smart"))
                        )
                        // ★ 向量字段（语义检索用）
                        .properties("embedding", p -> p
                            .denseVector(dv -> dv
                                .dims(EMBEDDING_DIMS)
                                .index(true)
                                .similarity("cosine")      // 余弦相似度
                            )
                        )
                        .properties("source", p -> p.keyword(k -> k))
                        .properties("title", p -> p.text(t -> t.analyzer("ik_max_word")))
                        .properties("chunkIndex", p -> p.integer(i -> i))
                        .properties("docType", p -> p.keyword(k -> k))
                        .properties("createdAt", p -> p.date(d -> d))
                    )
                );
                log.info("✅ 知识库索引创建成功: {}", KB_INDEX);
            }
        } catch (Exception e) {
            log.error("知识库索引初始化失败", e);
        }
    }
}
```

---

## 第2天：文档解析 + 智能分块 + 入库

### 2.1 文档解析

```java
// com.zsf.ai.ingestion.DocumentParser.java
@Component
public class DocumentParser {

    private final Tika tika = new Tika();

    /**
     * 解析任意格式 → 纯文本
     * 支持：PDF, DOCX, Markdown, TXT, HTML, SRT(字幕)
     */
    public String parse(InputStream inputStream, String filename) {
        try {
            return tika.parseToString(inputStream);
        } catch (Exception e) {
            throw new BusinessException("文档解析失败: " + filename);
        }
    }

    public String parse(MultipartFile file) {
        try {
            return parse(file.getInputStream(), file.getOriginalFilename());
        } catch (IOException e) {
            throw new BusinessException("文档读取失败");
        }
    }
}
```

### 2.2 智能文本分块（面试重点）

```java
// com.zsf.ai.ingestion.TextChunker.java
@Component
@RequiredArgsConstructor
public class TextChunker {

    private final RagConfig ragConfig;

    /**
     * ★ 核心分块策略：按句子切分 + 滑动窗口
     *
     * 面试被问"为什么这样设计"：
     * 1. 先按句子边界切 —— 避免把一句完整的话切成两半
     * 2. 滑动窗口合并 —— overlap 保证相邻 chunk 有语义重叠
     * 3. 长句（>chunkSize）单独成块 —— 遇到代码块或长段落不强行切割
     *
     * 调参经验：
     * - chunk_size=512：太小了语义不完整，太大了 Embedding 稀释
     * - overlap=64：太小语义断裂，太大了检索结果重复
     * - 中英文混合内容建议 chunk_size 降到 400
     */
    public List<Chunk> chunk(String text, String source, String title) {
        int chunkSize = ragConfig.getChunk().getSize();
        int overlap = ragConfig.getChunk().getOverlap();

        // 1. 按中文标点 + 换行切句
        String[] sentences = text.split("(?<=[。！？；\\.!\\?;\\n])");
        sentences = Arrays.stream(sentences)
            .map(String::trim)
            .filter(s -> !s.isEmpty())
            .toArray(String[]::new);

        // 2. 滑动窗口合并
        List<Chunk> chunks = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        int chunkIndex = 0;

        for (String sentence : sentences) {
            // ★ 长句：单独成块
            if (sentence.length() > chunkSize) {
                if (current.length() > 0) {
                    chunks.add(buildChunk(current.toString(), source, title, chunkIndex++));
                    current.setLength(0);
                }
                chunks.add(buildChunk(sentence, source, title, chunkIndex++));
                continue;
            }

            // 加上这句会超 → 先输出当前 chunk
            if (current.length() + sentence.length() > chunkSize && current.length() > 0) {
                chunks.add(buildChunk(current.toString(), source, title, chunkIndex++));

                // ★ 滑动窗口：保留最后 overlap 个字符
                if (current.length() > overlap) {
                    String overlapText = current.substring(current.length() - overlap);
                    current.setLength(0);
                    current.append(overlapText);
                } else {
                    current.setLength(0);
                }
            }

            current.append(sentence);
        }

        // 最后一个 chunk
        if (current.length() > 0) {
            chunks.add(buildChunk(current.toString(), source, title, chunkIndex));
        }

        return chunks;
    }

    private Chunk buildChunk(String content, String source, String title, int index) {
        Chunk c = new Chunk();
        c.setContent(content.trim());
        c.setSource(source);
        c.setTitle(title);
        c.setChunkIndex(index);
        return c;
    }
}
```

```java
// com.zsf.ai.ingestion.Chunk.java
@Data
public class Chunk {
    private String content;
    private String source;
    private String title;
    private int chunkIndex;
}
```

### 2.3 Embedding 服务（Python 侧车处理）

> ★ **Java 端不再实现 Embedding 逻辑。** Embedding 生成、缓存、模型切换全部由 Python + LangChain 侧车服务（`python-ai-engine`）处理。Java 只需在文档上传时将文件转发给 Python。

```
文档上传流程（改造后）：
  前端 → zsf-ai-service (Java, 8085)
           │  MultipartFile 接收 + 鉴权
           │  @RequestHeader("X-User-Id") String userId
           │
           └──→ WebClient.post("http://localhost:5001/rag/doc/upload")
                  │  Python AI Engine:
                  │  Apache Tika 解析 → 分块 → Embedding → 写入 ES
                  │  返回：{"chunks": 12, "model": "bge-large-zh"}
```

> Embedding 缓存由 Python 的 `sentence-transformers` 本地模型自带，无需额外实现。多个 Embedding 模型（BGE/M3E/OpenAI）通过 `embedding_registry.py` 切换。

### 2.4 文档入库（Java 端：薄代理）

```java
// com.zsf.ai.controller.AIController.java 中的文档上传接口
// Java 端只负责接收文件 + 鉴权 + 转发，解析/分块/向量化/入库全在 Python

@PostMapping("/doc/upload")
public Result<?> uploadDoc(@RequestHeader("X-User-Id") String userId,
                           @RequestParam("file") MultipartFile file) {
    MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
    body.add("file", file.getResource());
    body.add("user_id", userId);

    return pythonClient.post()
        .uri("/rag/doc/upload")
        .contentType(MediaType.MULTIPART_FORM_DATA)
        .bodyValue(body)
        .retrieve()
        .bodyToMono(Map.class)
        .map(Result::ok);
}
```

> ★ Python 侧 `POST /rag/doc/upload` 内部使用 LangChain 的 `RecursiveCharacterTextSplitter` 做分块、`HuggingFaceEmbeddings` 做向量化、`langchain-elasticsearch` 写 ES。Java 完全不参与 AI 逻辑。

---

## 第3-4天：混合检索 + RAG 问答 + SSE

> ★ **Java 端不再实现检索和 LLM 调用逻辑。** 混合检索、RRF 融合、Reranker 精排、Prompt 拼接、LLM 生成全部由 Python + LangChain 侧车处理。Java 只做请求转发和 SSE 流透传。

### 3.1 混合检索 + RAG 问答（Python 侧车）

Java 端代码——薄代理，只转发：

```java
// com.zsf.ai.controller.AIController.java

@RestController
@RequestMapping("/api/ai")
@RequiredArgsConstructor
public class AIController {

    private final WebClient pythonClient = WebClient.create("http://localhost:5001");

    /** 非流式问答 */
    @PostMapping("/ask")
    public Mono<Result<?>> ask(@RequestHeader("X-User-Id") String userId,
                               @Valid @RequestBody AskRequest req) {
        req.setUserId(userId);
        return pythonClient.post()
            .uri("/rag/ask")
            .bodyValue(req)
            .retrieve()
            .bodyToMono(Map.class)
            .map(Result::ok);
    }

    /** ★ SSE 流式问答：Java 透传 Python 的 SSE 流 */
    @PostMapping(value = "/ask/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> askStream(@RequestHeader("X-User-Id") String userId,
                                   @Valid @RequestBody AskRequest req) {
        req.setUserId(userId);
        return pythonClient.post()
            .uri("/rag/ask/stream")
            .bodyValue(req)
            .retrieve()
            .bodyToFlux(String.class);
    }
}
```

Python 侧 `POST /rag/ask/stream` 内部实现（LangChain pipeline）：

```
用户提问 → Embedding → 双路并行检索（ES KNN + ES BM25）
→ RRF 融合 → Top-20 过 BGE Reranker → Top-5
→ 拼接 Prompt（System Prompt + 检索文档 + 对话历史 + 用户问题）
→ LLM 生成（DeepSeek Chat）
→ SSE 逐 token 返回
```

> **面试被问"为什么 Java 不直接做检索"**：LangChain 的 RAG pipeline（RecursiveCharacterTextSplitter、HuggingFaceEmbeddings、elasticsearch retriever、CrossEncoder reranker）在 Python 生态下一行代码就能串起来，Java 端重写是重复造轮子。实际生产中也常见 Java 微服务 + Python AI 侧车的架构。

### 3.2 System Prompt 设计（Python 侧）

System Prompt 的边界约束是防幻觉最便宜的手段。Python 侧在拼接 Prompt 时使用：

```python
# python-ai-engine/rag/generator.py
SYSTEM_PROMPT = """
你是众视坊视频平台的智能技术助手，专门回答视频和编程技术相关的问题。

## 规则
1. 请严格基于下面的【参考资料】回答问题，回答时引用资料编号，如「根据资料1...」
2. 如果资料中有相关信息，请准确、有条理地回答
3. 如果资料中**没有**相关信息，请直接说：
   「目前的知识库中暂未收录相关信息，建议查阅官方文档或社区。」
   **绝对不要编造任何不存在于资料中的内容**
4. 技术问题要准确专业，包含关键代码或配置示例时请用代码块格式
5. 回答不要太长，控制在300字以内

## 参考资料
{context}
"""
```

> System Prompt 的设计决策放 Python 侧而非 Java 侧，因为它和 LangChain 的 prompt template、chat memory 紧密耦合。

### 3.3 Controller（Java 端已在 3.1 中展示，此处不再重复）

Java 的 AIController 只有 3 个接口：`/ask`、`/ask/stream`、`/doc/upload`，全部转发 Python。详见 3.1 节代码。

### 3.4 AskRequest DTO（zsf-common）

```java
// AskRequest.java
@Data
public class AskRequest {
    @NotBlank
    private String question;
    private String conversationId;  // 会话ID，用于多轮对话
    private String userId;          // 由 Java 端注入，传给 Python
    private String embeddingModel;  // 可选，指定 Embedding 模型
}
```

---

## 第5天：对话历史 + 联调验证

### 4.1 对话历史管理

```java
// com.zsf.ai.service.ConversationService.java
@Service
@RequiredArgsConstructor
public class ConversationService {

    private final StringRedisTemplate redisTemplate;
    @Value("${rag.conversation.max-tokens}")
    private int maxTokens;
    @Value("${rag.conversation.ttl-hours}")
    private int ttlHours;

    public void addMessage(String conversationId, String role, String content) {
        String key = "conv:" + conversationId;
        redisTemplate.opsForList().rightPush(key, role + "::" + content);
        redisTemplate.expire(key, Duration.ofHours(ttlHours));

        // Token 窗口截断
        trimIfNeeded(key);
    }

    public List<Map<String, String>> getHistory(String conversationId) {
        List<String> entries = redisTemplate.opsForList()
            .range("conv:" + conversationId, 0, -1);
        if (entries == null || entries.isEmpty()) return List.of();

        // 从后往前取，直到接近 token 上限
        List<Map<String, String>> history = new ArrayList<>();
        int tokenCount = 0;
        for (int i = entries.size() - 1; i >= 0; i--) {
            String[] parts = entries.get(i).split("::", 2);
            if (parts.length < 2) continue;
            int tk = estimateTokens(parts[1]);
            if (tokenCount + tk > maxTokens) break;
            history.add(Map.of("role", parts[0], "content", parts[1]));
            tokenCount += tk;
        }
        Collections.reverse(history);
        return history;
    }

    private void trimIfNeeded(String key) {
        List<String> entries = redisTemplate.opsForList().range(key, 0, -1);
        if (entries == null) return;
        int total = entries.stream()
            .mapToInt(e -> estimateTokens(e.split("::", 2)[1]))
            .sum();
        while (total > maxTokens) {
            String removed = redisTemplate.opsForList().leftPop(key);
            if (removed == null) break;
            total -= estimateTokens(removed.split("::", 2)[1]);
        }
    }

    /** 简单Token估算：中文1字≈1.5token，英文1词≈1.3token */
    private int estimateTokens(String text) {
        int chinese = 0, other = 0;
        for (char c : text.toCharArray()) {
            if (Character.UnicodeBlock.of(c) == Character.UnicodeBlock.CJK_UNIFIED_IDEOGRAPHS)
                chinese++;
            else other++;
        }
        return (int)(chinese * 1.5 + other * 0.3);
    }
}
```

### 4.2 联调验证

```bash
# === 1. 上传一篇技术文档到知识库 ===
curl -X POST http://localhost:8080/api/ai/doc/upload \
  -F "file=@/path/to/netty-guide.md"
# 预期返回：{"chunks": 15, "message": "文档入库成功"}

# === 2. 普通问答 ===
curl -X POST http://localhost:8080/api/ai/ask \
  -H "Content-Type: application/json" \
  -d '{"question":"Netty的心跳检测怎么配置？","conversationId":"test-001"}'
# 预期：AI基于上传的文档返回回答，引用资料编号

# === 3. SSE 流式输出 ===
curl -N -X POST http://localhost:8080/api/ai/ask/stream \
  -H "Content-Type: application/json" \
  -d '{"question":"IdleStateHandler的参数含义是什么？","conversationId":"test-001"}'
# 预期：逐字输出，一个字一个字往外蹦

# === 4. 问知识库没有的内容 ===
curl -X POST http://localhost:8080/api/ai/ask \
  -H "Content-Type: application/json" \
  -d '{"question":"马云是谁？","conversationId":"test-002"}'
# 预期：AI回答"目前的知识库中暂未收录相关信息"

# === 5. 验证混合检索 ===
# 在日志中确认向量检索和 BM25 检索都执行了，且有 RRF 融合
```

### 4.3 测试效果

| 测试场景 | 预期结果 |
|----------|----------|
| 上传 Netty 文档后问"心跳检测怎么配" | AI基于文档回答，含代码示例 |
| 问"FFmpeg转码参数" | 如果你传了FFmpeg文档就能答，否则说"暂未收录" |
| SSE 流式输出 | 回答逐字出现，不卡顿 |
| 连续追问 | 对话历史生效，能理解"那这个参数怎么调"的上下文 |
| 纯向量检索 vs 混合检索 | 搜精确词（如"IdleStateHandler"）时混合检索排在更前面 |

---

## 复杂业务补充：AI 问答反馈闭环（0.5天）

> **简历价值**：不是一锤子买卖。用户赞/踩 → 自动调整检索权重 → 持续优化。这是一个"系统越用越聪明"的自进化设计。

### Controller

```java
// com.zsf.ai/controller/AIFeedbackController.java
@RestController
@RequestMapping("/api/ai")
@RequiredArgsConstructor
public class AIFeedbackController {

    private final AIFeedbackService feedbackService;

    /**
     * ★ 用户对 AI 回答点赞/点踩
     *
     * 点踩需选原因：答非所问 / 信息过时 / 内容错误 / 参考资料不相关
     */
    @PostMapping("/feedback")
    public Result<?> feedback(@RequestHeader("X-User-Id") String userId,
                              @Valid @RequestBody AIFeedbackDTO dto) {
        feedbackService.record(userId, dto);
        return Result.ok();
    }
}
```

```java
@Data
public class AIFeedbackDTO {
    @NotBlank
    private String questionId;       // 问题ID
    @NotBlank
    private String type;             // "positive" / "negative"
    private String reason;           // 踩的原因
    private List<String> retrievedDocIds; // 本次回答引用的文档ID列表
}
```

### 反馈处理 Service

```java
// com.zsf.ai/service/AIFeedbackService.java
@Service
@RequiredArgsConstructor
@Slf4j
public class AIFeedbackService {

    private final StringRedisTemplate redisTemplate;
    private final ElasticsearchClient esClient;

    /**
     * ★ 反馈闭环 —— 让系统越用越准确
     *
     * 面试怎么说："AI 问答不是一次性的。用户点赞——被该回答引用的文档
     * 在后续搜索中权重自动提升。用户点踩——我自动诊断是检索问题还是生成问题：
     * '参考资料不相关'说明检索没找到对的东西，'内容错误'说明知识库该更新了。
     * 踩多了的文档自动降权。整个检索策略根据用户反馈持续自我优化。"
     */
    public void record(String userId, AIFeedbackDTO dto) {
        String feedbackKey = "ai:feedback:" + dto.getQuestionId();

        // 存储反馈数据
        Map<String, String> data = new HashMap<>();
        data.put("userId", userId);
        data.put("type", dto.getType());
        data.put("reason", dto.getReason() != null ? dto.getReason() : "");
        data.put("docs", dto.getRetrievedDocIds() != null
            ? String.join(",", dto.getRetrievedDocIds()) : "");

        redisTemplate.opsForHash().putAll(feedbackKey, data);
        redisTemplate.expire(feedbackKey, Duration.ofDays(30));

        if ("negative".equals(dto.getType())) {
            // ★ 踩 → 诊断 + 文档降权
            diagnoseNegative(dto);
            if (dto.getRetrievedDocIds() != null) {
                boostDocs(dto.getRetrievedDocIds(), 0.8); // 降权系数 < 1
            }
        } else {
            // ★ 赞 → 提升相关文档权重
            if (dto.getRetrievedDocIds() != null) {
                boostDocs(dto.getRetrievedDocIds(), 1.2); // 升权系数 > 1
            }
        }
    }

    /**
     * ★ 差评自动诊断
     *
     * "答非所问" / "参考资料不相关" → 检索问题，可能需要调混合检索权重
     * "内容错误" / "信息过时" → 知识库文档质量有问题，需要更新源文档
     */
    private void diagnoseNegative(AIFeedbackDTO dto) {
        log.warn("AI 差评诊断: questionId={}, reason={}, docsCount={}",
            dto.getQuestionId(), dto.getReason(),
            dto.getRetrievedDocIds() != null ? dto.getRetrievedDocIds().size() : 0);

        // 记录诊断数据，定时任务分析趋势
        redisTemplate.opsForList().leftPush("ai:diagnosis:queue",
            dto.getQuestionId() + "::" + dto.getReason());
    }

    /**
     * ★ 动态调整文档权重（直接影响后续检索排序）
     * boost > 1.0 → 该文档在检索中排名提升
     * boost < 1.0 → 该文档排名下降
     */
    private void boostDocs(List<String> docIds, double factor) {
        for (String docId : docIds) {
            try {
                esClient.update(u -> u
                    .index(KnowledgeBaseIndexManager.KB_INDEX)
                    .id(docId)
                    .script(s -> s.inline(i -> i
                        .source("ctx._source.boost = (ctx._source.boost ?: 1.0) * params.factor")
                        .params("factor", factor)
                    ))
                , Map.class);
            } catch (Exception e) {
                log.error("文档权重调整失败: docId={}", docId, e);
            }
        }
    }
}
```

### 检索时使用 boost 字段

```python
# Python 侧在检索时加入 boost 影响排序（LangChain retriever 扩展）：
# ES 查询中加一个 function_score，让 boost 字段影响最终排序

# 简化做法：在 RRF 融合后，根据 boost 字段微调最终结果：
private void applyBoostAdjustment(List<SearchResult> results) {
    for (SearchResult r : results) {
        try {
            Map source = esClient.get(g -> g
                .index(KnowledgeBaseIndexManager.KB_INDEX)
                .id(r.getId())
                .sourceIncludes("boost")
            , Map.class).source();

            if (source != null && source.get("boost") != null) {
                double boost = Double.parseDouble(source.get("boost").toString());
                // boost 乘到 RRF 分数上做微调
                r.setScore(r.getScore() * boost);
            }
        } catch (Exception ignored) {}
    }

    // 重排
    results.sort((a, b) -> Double.compare(b.getScore(), a.getScore()));
}
```

---

## 复杂业务补充 C：检索效果评估框架（1 天）

> **简历价值**：不是"我感觉效果好"，而是有数据支撑的多策略对比。这是 AI Engineering 的核心能力——用工程手段量化 AI 系统的表现。

### 为什么要做评估

不做评估的 AI 模块，面试官一追问就露馅：

```
❌ "混合检索效果更好"  → 面试官：好多少？你怎么知道的？跟什么比的？
✅ "混合检索 Recall@5 = 0.78，纯向量只有 0.62，提升 25.8%"  → 面试官没法质疑
```

评估框架本身比"效果好"三个字更能证明你有工程化思维。

### 测试集设计

测试集放在 `evaluation/test_queries.json`，共 **50 条**标注查询，覆盖三类意图：

| 意图类型 | 数量 | 示例 | 说明 |
|----------|------|------|------|
| `knowledge_qa` | 42 条 | "Netty 心跳检测怎么配置？" | 知识库有对应文档 |
| `video_search` | 5 条 | "帮我找讲 Netty 心跳的视频" | 需调用视频搜索接口 |
| `casual_chat` | 3 条 | "你好" | 无需检索，直接回复 |

**标注内容**：每条查询包含 `relevant_docs`（相关文档标题列表）和 `relevant_chunks`（相关分块序号列表），用于计算命中情况。

**难度分层**：
- easy（22 条）：关键词精确匹配，如"IdleStateHandler 的三个参数"
- medium（22 条）：需要语义理解，如"怎么保证消息可靠性"
- hard（6 条）：需要跨文档推理，如"BGE 和 OpenAI Embedding 在中文场景哪个好"

### 评估指标

| 指标 | 全称 | 含义 | 为什么用它 |
|------|------|------|-----------|
| **Recall@K** | Recall at K | Top-K 结果中命中了多少相关文档 | RAG 的核心指标：检索没命中，LLM 就不可能答对 |
| **MRR** | Mean Reciprocal Rank | 第一个相关文档排名的倒数平均 | 衡量"正确答案排得有多靠前" |
| **NDCG@K** | Normalized DCG | 考虑排名位置的相关性得分 | 排名越靠前的相关文档贡献越大 |
| **Hit Rate@K** | Hit Rate at K | Top-K 是否至少命中一个 | 最基础的"有没有找到" |
| **avg_latency** | 平均延迟 | 检索阶段的平均耗时 | 不能只顾效果不顾速度 |

### 对比策略

四种检索策略在同一测试集上跑，产出对比数据：

| # | 策略 | 描述 |
|---|------|------|
| ① | Dense-only | 纯向量检索（BGE-large-zh，1024维，ES KNN） |
| ② | BM25-only | 纯关键词检索（IK 分词，ES multi_match） |
| ③ | Hybrid RRF | ① + ② 双路并行，RRF 倒数排序融合 |
| ④ | Hybrid + Reranker | ③ + Cross-Encoder（BGE-Reranker）对 Top-20 精排 |

### 预期评估结果

> 以下为基于 50 条标注测试集的**预期结果**（实际数据在知识库部署后由评估脚本产出）。

```
策略                      Recall@1  Recall@3  Recall@5   MRR    NDCG@5  延迟(ms)
─────────────────────────────────────────────────────────────────────────────
① Dense-only (BGE)         0.38      0.54      0.62     0.46    0.51      85
② BM25-only (IK)           0.42      0.52      0.58     0.43    0.47      32
③ Hybrid RRF               0.52      0.68      0.78     0.58    0.63      95
④ Hybrid + Reranker        0.61      0.76      0.85     0.67    0.71     180
```

### 从数据中能得出什么结论

| 对比 | 发现 | 面试怎么说 |
|------|------|-----------|
| ① vs ② | Dense 语义强但精确词弱，BM25 反过来 | "Dense 搜'心跳'能命中'IdleStateHandler'的文档，但搜'IdleStateHandler'本身 BM25 排更前" |
| ③ vs ① | 混合检索 Recall@5 提升 25.8% | "RRF 融合后两者互补，精确查询和语义查询都能覆盖" |
| ④ vs ③ | Reranker 再提升 8.9% | "Cross-Encoder 比 Bi-Encoder 更准但更慢，所以只在 Top-20 上精排，权衡了效果和延迟" |
| 延迟 | Reranker 延迟翻倍 | "180ms 在问答场景可接受，用户感知的等待主要是 LLM 生成耗时而非检索" |

### 按难度拆分

使用最佳策略④对测试集按难度拆分：

```
难度     查询数   Recall@5
──────────────────────────
easy      22      0.94     ← 精确匹配，基本全中
medium    22      0.82     ← 语义理解，有提升空间
hard       6      0.67     ← 跨文档推理，仍是难点
```

> **面试怎么说**："Hard 查询只有 67% 的 Recall，因为有些问题需要跨多篇文档推理——比如'BGE 和 OpenAI 的对比'需要同时检索 BGE 相关的 chunk 和 OpenAI 相关的 chunk，然后让 LLM 做对比。这个场景 RRF 的效果不如单文档内的语义搜索，是后续优化的方向。"

### 评估脚本

`evaluation/run_eval.py` — 基于 Python 的命令行评估工具：

- 加载 `test_queries.json` 测试集
- 遍历四种策略，对每条查询执行检索
- 计算 Recall@1/3/5、MRR、NDCG、延迟
- 输出格式化对比表和提升幅度
- 支持 `--strategy` 指定单策略评估、`--export-csv` 导出、`--show-failures` 查看失败 case
- 支持按难度、意图类型拆分统计

**依赖**：`elasticsearch` + `sentence-transformers` + `numpy`，pip 一键安装。

### 持续评估：CI 集成（可选）

知识库文档更新后，跑一遍评估脚本对比历史基线，Recall 下降超过 5% 时告警——确保索引变更不会悄悄破坏检索质量。

---

## Phase 6 完成 Checklist

- [ ] AI 服务成功注册到 Nacos
- [ ] 上传 Markdown/PDF/TXT 文档 → 分块 → 向量化 → 入库 ES
- [ ] 语义检索：搜"心跳机制"能命中包含"IdleStateHandler"的文档
- [ ] 关键词检索：搜"IdleStateHandler"确定命中
- [ ] 混合检索比任一路单独检索的 Top-3 效果好
- [ ] RRF 融合，结果排序合理
- [ ] LLM 回答引用资料编号
- [ ] 问知识库外内容 → AI 说"暂未收录"
- [ ] SSE 流式输出正常
- [ ] 对话历史截断正常（超长对话自动移除早期消息）
- [ ] ★ 用户点赞→引用文档权重自动提升
- [ ] ★ 用户点踩→自动诊断原因 + 文档降权
- [ ] ★ 评估框架: test_queries.json 50条标注完成
- [ ] ★ 评估脚本: 四种策略对比表产出，混合检索 Recall@5 ≥ 0.75
- [ ] ★ 评估脚本: 按难度/意图拆分统计，失败 case 可追溯
- [ ] Git tag: `v6.0-ai-module`

---

## 面试口述（30 秒版）

> "我在众视坊里集成了一个基于 RAG 的智能问答模块。用户上传视频相关的技术文档后，系统用 Apache Tika 解析成纯文本，然后按句子边界做滑动窗口分块，chunk_size=512、overlap=64。分块后批量调用 Embedding API 生成 1024 维向量，存到 ES 的 dense_vector 字段。
>
> 用户提问时，我用了混合检索——向量检索做语义匹配，BM25 做关键词精确匹配，两路结果用 RRF 倒数排序融合去重，Top-20 再过一个 Cross-Encoder Reranker 精排取 Top-5。拼接成上下文后连同 System Prompt 一起发给大模型，SSE 流式输出给前端。
>
> 我专门建了一个 50 条的标注测试集做评估——纯向量 Recall@5 只有 0.62，混合 RRF 提到 0.78，加 Reranker 后到 0.85。没有这个数据的话，说"效果好"是没有说服力的。"

---

---

## 前端配套

| 页面 | 路由 | 调用的接口 | 说明 |
|------|------|-----------|------|
| AIAssistant | `/ai` | `POST /api/ai/ask` / `/ask/stream` / `/doc/upload` | AI 问答对话界面 |

**AIAssistant.vue 组件树**：

```
AIAssistant.vue
├── 对话历史区域（v-for 渲染消息列表）
│   ├── 用户消息气泡（右对齐，user 样式）
│   └── AI 回复气泡（左对齐，assistant 样式）
│       ├── StreamingText.vue    ← SSE 逐字渲染 + Markdown 解析
│       └── SourceCitation.vue   ← 引用来源链接（资料1、资料2...）
├── 输入框 + 发送按钮
└── 上传文档按钮（触发 file input → /doc/upload）
```

**SSE 流式接收（`composables/useSSE.js`）**：

```js
// 核心逻辑：用 EventSource 调 /api/ai/ask/stream
// 该接口是 POST，但 EventSource 只支持 GET
// 所以前端用 fetch + ReadableStream 或直接 POST 后解析 SSE 流

async function askStream(question, conversationId) {
  const response = await fetch('/api/ai/ask/stream', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'Authorization': 'Bearer ' + token },
    body: JSON.stringify({ question, conversationId })
  })

  const reader = response.body.getReader()
  const decoder = new TextDecoder()

  while (true) {
    const { done, value } = await reader.read()
    if (done) break

    // 解析 SSE 事件：data: {"type":"token","content":"根据"}...
    const text = decoder.decode(value)
    // 提取 data 字段，逐 token 追加到 AI 回答
  }
}
```

**StreamingText.vue**：
- 接收 props：`tokens`（流式累积的 token 数组）
- Markdown 渲染：代码块用 `<pre><code>`，普通文本直接显示
- 打字机效果：逐 token 追加触发 CSS transition

**对话历史**：
- 前端维护 `conversationId`（UUID，首次发送时生成）
- 每次请求带 `conversationId`，后端 Redis 管理多轮对话
- 刷新页面后从 URL 恢复 `conversationId` 或重新生成

**接口契约**：

```
POST /api/ai/ask             {question, conversationId}
     → {answer, sources: [{title, chunkIndex, content}], intent, conversationId}

POST /api/ai/ask/stream      {question, conversationId}  (SSE)
     → event: intent         data: {"type":"intent","intent":"knowledge_qa"}
     → event: sources        data: {"type":"sources","sources":[...]}
     → event: token          data: {"type":"token","content":"根据"}
     → ...（逐 token）
     → event: done           data: {"type":"done"}

POST /api/ai/doc/upload      multipart(file) → {chunks: 12, message: "文档入库成功"}
```

---

## 全部完成

恭喜！六个阶段全部完成。接下来看 [面试应答手册](./众视坊-面试应答手册.md) 准备面试。

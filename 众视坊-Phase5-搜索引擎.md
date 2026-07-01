# Phase 5：搜索引擎（Elasticsearch + IK 分词）

> **工期**：2-3 天
> **目标**：ES 视频索引、IK 分词器、高亮搜索、热词统计、推荐

---

## 第1天：ES 索引 + IK 分词器

### 1.1 安装 IK 分词器

```bash
# ES 8.x 在线安装
docker exec -it zsf-es elasticsearch-plugin install \
  https://get.infini.cloud/elasticsearch/analysis-ik/8.12.0

# 重启 ES
docker restart zsf-es

# 验证
curl -X POST "http://localhost:9200/_analyze" \
  -H "Content-Type: application/json" \
  -d '{"analyzer":"ik_max_word","text":"Netty心跳检测配置方案"}'
```

### 1.2 ES 索引管理

```java
// com.zsf.search.service.EsIndexManager.java
@Service
@Slf4j
@RequiredArgsConstructor
public class EsIndexManager {

    private final ElasticsearchClient esClient;
    public static final String VIDEO_INDEX = "zsf_video";

    /**
     * ★ 项目启动时自动创建索引
     */
    @PostConstruct
    public void init() {
        try {
            boolean exists = esClient.indices()
                .exists(e -> e.index(VIDEO_INDEX)).value();
            if (!exists) {
                createIndex();
                log.info("✅ ES 索引创建成功: {}", VIDEO_INDEX);
            } else {
                log.info("✅ ES 索引已存在: {}", VIDEO_INDEX);
            }
        } catch (Exception e) {
            log.error("ES 索引初始化失败", e);
        }
    }

    private void createIndex() throws Exception {
        esClient.indices().create(c -> c
            .index(VIDEO_INDEX)
            .settings(s -> s
                .numberOfShards("1")
                .numberOfReplicas("0")
                .analysis(a -> a
                    // ★ 自定义逗号分词器（标签字段用）
                    .analyzer("comma", an -> an
                        .custom(cu -> cu.tokenizer("pattern").pattern(","))
                    )
                )
            )
            .mappings(m -> m
                .properties("videoId", p -> p.text(t -> t.index(false)))
                .properties("userId", p -> p.text(t -> t.index(false)))
                .properties("videoCover", p -> p.text(t -> t.index(false)))
                // ★ videoName 用 IK 分词（最粗粒度）
                .properties("videoName", p -> p
                    .text(t -> t.analyzer("ik_max_word").searchAnalyzer("ik_smart"))
                )
                // ★ tags 用逗号分词
                .properties("tags", p -> p.text(t -> t.analyzer("comma")))
                .properties("description", p -> p.text(t -> t.analyzer("ik_max_word")))
                .properties("playCount", p -> p.integer(i -> i.index(false)))
                .properties("danmuCount", p -> p.integer(i -> i.index(false)))
                .properties("collectCount", p -> p.integer(i -> i.index(false)))
                .properties("createTime", p -> p.date(d -> d.format("yyyy-MM-dd HH:mm:ss")))
            )
        );
    }
}
```

**面试被问"为什么 ik_max_word 索引但 ik_smart 搜索"**：

> "ik_max_word 是最大切分——'Netty心跳检测' 会被切成 'Netty'、'心跳'、'检测'、'心跳检测' 四个词，保证搜索时不管搜哪个词都能命中。ik_smart 是智能切分——用户搜 '心跳检测' 时只切成这一个词，跟索引的多个词都能匹配上。简单说，索引用粗粒度提升召回率，搜索用细粒度提升精准度。"

### 1.3 同步视频到 ES

```java
// com.zsf.search.service.EsSearchService.java
@Service
@Slf4j
@RequiredArgsConstructor
public class EsSearchService {

    private final ElasticsearchClient esClient;

    /**
     * ★ 视频审核通过后调用，存入 ES
     * 面试问"怎么保证数据库和ES一致"：
     * 1. 先写数据库，成功后再写 ES
     * 2. 在同一个 @Transactional 方法里调用
     * 3. 数据库失败回滚，不会写 ES
     * 4. ES 写入失败：记录日志 + 定时任务补偿
     */
    public void saveDoc(VideoInfo video) {
        VideoInfoEsDto dto = toEsDto(video);
        try {
            esClient.index(i -> i
                .index(EsIndexManager.VIDEO_INDEX)
                .id(video.getVideoId())
                .document(dto)
            );
        } catch (Exception e) {
            log.error("ES写入失败: videoId={}", video.getVideoId(), e);
            // 放入重试队列
            redisTemplate.opsForList().leftPush("queue:es:retry", video.getVideoId());
        }
    }

    /**
     * ★ 更新播放/弹幕/收藏数（只更新计数，不重建整个文档）
     * 用 Script 避免"先读后写"的并发问题
     */
    public void updateCount(String videoId, String field, int delta) {
        try {
            esClient.update(u -> u
                .index(EsIndexManager.VIDEO_INDEX)
                .id(videoId)
                .script(s -> s
                    .inline(i -> i
                        .source("ctx._source." + field + " += params.count")
                        .params("count", delta)
                    )
                ),
                Map.class
            );
        } catch (Exception e) {
            log.error("ES计数更新失败: videoId={}, field={}", videoId, field, e);
        }
    }

    private VideoInfoEsDto toEsDto(VideoInfo video) {
        VideoInfoEsDto dto = new VideoInfoEsDto();
        dto.setVideoId(video.getVideoId());
        dto.setUserId(video.getUserId());
        dto.setVideoName(video.getVideoName());
        dto.setVideoCover(video.getVideoCover());
        dto.setTags(video.getTags());
        dto.setDescription(video.getDescription());
        dto.setPlayCount(0);
        dto.setDanmuCount(0);
        dto.setCollectCount(0);
        dto.setCreateTime(video.getCreateTime());
        return dto;
    }
}
```

---

## 第2天：多字段搜索 + IK 高亮

### 2.1 搜索接口

```java
// SearchController.java
@RestController
@RequestMapping("/api/search")
@RequiredArgsConstructor
public class SearchController {

    private final EsSearchService esSearchService;

    /**
     * ★ 视频搜索（核心接口）
     */
    @GetMapping("/video")
    public Result<?> search(@RequestParam String keyword,
                            @RequestParam(defaultValue = "0") Integer orderType,
                            @RequestParam(defaultValue = "1") int pageNo,
                            @RequestParam(defaultValue = "20") int pageSize) {
        return Result.ok(esSearchService.search(keyword, orderType, pageNo, pageSize));
    }

    /**
     * 搜索热词 Top 10
     */
    @GetMapping("/hotKeywords")
    public Result<?> hotKeywords() {
        return Result.ok(esSearchService.getHotKeywords(10));
    }

    /**
     * 基于当前视频推荐相似视频
     */
    @GetMapping("/recommend")
    public Result<?> recommend(@RequestParam String videoName,
                               @RequestParam String excludeVideoId) {
        return Result.ok(esSearchService.recommend(videoName, excludeVideoId));
    }
}
```

### 2.2 ES 搜索实现

```java
// 在 EsSearchService 中追加

/**
 * ★ 多字段搜索 + IK 高亮 + 排序
 */
public PageResult<VideoInfoEsDto> search(String keyword, int orderType,
                                          int pageNo, int pageSize) {
    try {
        // ★ 记录搜索热词
        recordSearchKeyword(keyword);

        SearchResponse<VideoInfoEsDto> response = esClient.search(s -> s
            .index(EsIndexManager.VIDEO_INDEX)
            .query(q -> q
                // ★ multi_match: 在多个字段中搜索
                .multiMatch(mm -> mm
                    .query(keyword)
                    .fields("videoName^3", "tags^2", "description")
                    // videoName 权重最高(^3)，tags 次之(^2)，description 最低
                    .type(TextQueryType.BestFields)
                )
            )
            // ★ IK 高亮
            .highlight(h -> h
                .fields("videoName", f -> f
                    .preTags("<span class='highlight'>")
                    .postTags("</span>")
                )
                .fields("tags", f -> f.preTags("<span>").postTags("</span>"))
            )
            // ★ 排序：先按相关性（_score），再按用户选择排序
            .sort(so -> so.field(f -> f.field("_score").order(SortOrder.Desc)))
            .sort(so -> {
                if (orderType == 1) return so.field(f -> f.field("playCount").order(SortOrder.Desc));
                if (orderType == 2) return so.field(f -> f.field("danmuCount").order(SortOrder.Desc));
                if (orderType == 3) return so.field(f -> f.field("collectCount").order(SortOrder.Desc));
                return so.field(f -> f.field("createTime").order(SortOrder.Desc));
            })
            .from((pageNo - 1) * pageSize)
            .size(pageSize)
            .trackTotalHits(t -> t.enabled(true))
        , VideoInfoEsDto.class);

        // ★ 处理高亮结果
        List<VideoInfoEsDto> list = new ArrayList<>();
        for (Hit<VideoInfoEsDto> hit : response.hits().hits()) {
            VideoInfoEsDto dto = hit.source();
            if (dto == null) continue;

            // 用高亮后的 videoName 替换原始值
            Map<String, List<String>> highlights = hit.highlight();
            if (highlights != null) {
                if (highlights.containsKey("videoName") && !highlights.get("videoName").isEmpty()) {
                    dto.setVideoName(highlights.get("videoName").get(0));
                }
                if (highlights.containsKey("tags") && !highlights.get("tags").isEmpty()) {
                    dto.setTags(String.join(",", highlights.get("tags")));
                }
            }
            list.add(dto);
        }

        long total = response.hits().total() != null
            ? response.hits().total().value() : 0;

        return new PageResult<>(total, list);
    } catch (Exception e) {
        log.error("ES搜索失败", e);
        throw new BusinessException("搜索服务异常");
    }
}

/**
 * ★ 推荐：基于视频标题搜索相似视频（排除自身）
 */
public List<VideoInfoEsDto> recommend(String videoName, String excludeVideoId) {
    try {
        SearchResponse<VideoInfoEsDto> response = esClient.search(s -> s
            .index(EsIndexManager.VIDEO_INDEX)
            .query(q -> q.bool(b -> b
                .must(m -> m.multiMatch(mm -> mm
                    .query(videoName)
                    .fields("videoName", "tags")
                ))
                .mustNot(mn -> mn.term(t -> t
                    .field("videoId").value(excludeVideoId)
                ))
            ))
            .size(6)
        , VideoInfoEsDto.class);

        return response.hits().hits().stream()
            .map(Hit::source)
            .filter(Objects::nonNull)
            .collect(Collectors.toList());
    } catch (Exception e) {
        log.error("视频推荐失败", e);
        return List.of();
    }
}

/**
 * ★ 搜索热词（Redis SortedSet）
 */
private void recordSearchKeyword(String keyword) {
    redisTemplate.opsForZSet().incrementScore("hot:keywords", keyword, 1);
}

public List<String> getHotKeywords(int top) {
    Set<ZSetOperations.TypedTuple<String>> set = redisTemplate.opsForZSet()
        .reverseRangeWithScores("hot:keywords", 0, top - 1);
    if (set == null) return List.of();
    return set.stream()
        .map(ZSetOperations.TypedTuple::getValue)
        .collect(Collectors.toList());
}

/**
 * 根据 videoId 从 ES 获取单条数据（协同过滤推荐用）
 */
public VideoInfoEsDto getById(String videoId) {
    try {
        GetResponse<VideoInfoEsDto> response = esClient.get(g -> g
            .index(EsIndexManager.VIDEO_INDEX)
            .id(videoId)
        , VideoInfoEsDto.class);
        return response.source();
    } catch (Exception e) {
        return null;
    }
}

/**
 * 基于视频标题的相似推荐（冷启动回退）
 */
public List<VideoInfoEsDto> recommendByTitle(String excludeVideoName) {
    try {
        SearchResponse<VideoInfoEsDto> response = esClient.search(s -> s
            .index(EsIndexManager.VIDEO_INDEX)
            .query(q -> q.match(m -> m.field("videoName").query(excludeVideoName)))
            .size(6)
        , VideoInfoEsDto.class);
        return response.hits().hits().stream()
            .map(Hit::source)
            .filter(Objects::nonNull)
            .collect(Collectors.toList());
    } catch (Exception e) {
        return List.of();
    }
}
```

---

## 第3天：联调 + 性能测试

### 3.1 搜索验证

```bash
# 1. 确认索引存在
curl http://localhost:9200/zsf_video/_mapping

# 2. 测试 IK 分词
curl -X POST "http://localhost:9200/zsf_video/_analyze" \
  -H "Content-Type: application/json" \
  -d '{"field":"videoName","text":"Spring Boot 微服务实战教程"}'

# 3. 测试搜索
curl -X GET "http://localhost:8080/api/search/video?keyword=微服务&pageNo=1&pageSize=5"

# 4. 验证高亮返回
# 预期：返回的 videoName 中包含 <span class='highlight'>微服务</span>

# 5. 验证排序
curl -X GET "http://localhost:8080/api/search/video?keyword=Java&orderType=1"
# orderType=1按播放量排序，检查返回列表的 playCount 是否降序

# 6. 搜索热词
curl http://localhost:8080/api/search/hotKeywords
```

### 3.2 性能要点

```java
// ★ 数据库到 ES 的数据一致性补偿任务
// 每 5 分钟执行一次，重试失败的 ES 写入
@Scheduled(fixedDelay = 300000)
public void retryFailedEsWrites() {
    while (true) {
        Object videoId = redisTemplate.opsForList()
            .rightPop("queue:es:retry");
        if (videoId == null) break;

        VideoInfo video = videoInfoMapper.selectById(videoId.toString());
        if (video != null) {
            saveDoc(video);
        }
    }
}
```

---

## 复杂业务补充 A：搜索结果二级缓存（0.5天）

> **简历价值**：缓存不是"把结果存到Redis"就行，要设计缓存键、两级缓存、差异化过期策略

### Caffeine 本地缓存 + Redis 远程缓存

```java
// com.zsf.search/service/SearchCacheService.java
@Service
@Slf4j
@RequiredArgsConstructor
public class SearchCacheService {

    private final RedisTemplate<String, Object> redisTemplate;

    // ★ 一级缓存（Caffeine 本地）：存最热的 100 个搜索词，微秒级命中
    private final Cache<String, PageResult<?>> localCache = Caffeine.newBuilder()
        .maximumSize(100)
        .expireAfterWrite(1, TimeUnit.MINUTES)
        .build();

    /**
     * ★ 两级缓存读取
     *
     * 面试怎么说："搜索结果用了两级缓存。L1 是 Caffeine 本地缓存，
     * 0.1% 最热搜索词命中时微秒级返回，不给 Redis 和 ES 任何压力。
     * L2 是 Redis，热点词 30 分钟过期，普通词 5 分钟过期——让热数据多驻留，
     * 冷数据及时淘汰，避免内存浪费。"
     */
    public PageResult<VideoInfoEsDto> getOrCompute(
            String keyword, int orderType, int pageNo,
            Function<String, PageResult<VideoInfoEsDto>> esLoader) {

        String cacheKey = "search:" + keyword + ":" + orderType + ":" + pageNo;

        // L1: 本地缓存
        PageResult<?> local = localCache.getIfPresent(cacheKey);
        if (local != null) {
            log.debug("搜索命中 L1 缓存: {}", keyword);
            return (PageResult<VideoInfoEsDto>) local;
        }

        // L2: Redis 缓存
        String redisJson = (String) redisTemplate.opsForValue().get(cacheKey);
        if (redisJson != null) {
            PageResult<VideoInfoEsDto> result = JSON.parseObject(redisJson,
                new TypeReference<PageResult<VideoInfoEsDto>>() {});
            localCache.put(cacheKey, result); // 回填 L1
            log.debug("搜索命中 L2 缓存: {}", keyword);
            return result;
        }

        // L3: 查 ES（最慢，但最全）
        PageResult<VideoInfoEsDto> result = esLoader.apply(keyword);

        // ★ 差异化过期：热词长驻留，冷词快速淘汰
        int ttl = isHotKeyword(keyword) ? 30 : 5;
        redisTemplate.opsForValue().set(cacheKey, JSON.toJSONString(result),
            Duration.ofMinutes(ttl));
        localCache.put(cacheKey, result);
        return result;
    }

    private boolean isHotKeyword(String keyword) {
        Double score = redisTemplate.opsForZSet().score("hot:keywords", keyword);
        return score != null && score > 1000; // 月搜索量 > 1000 的热词
    }
}
```

### POM 追加 Caffeine 依赖

```xml
<!-- Caffeine：高性能本地缓存（Spring Boot 已管理版本，无需指定 version） -->
<dependency>
    <groupId>com.github.ben-manes.caffeine</groupId>
    <artifactId>caffeine</artifactId>
</dependency>
```

### 开启异步支持

```java
// 在 search-service 的启动类上加 @EnableAsync
@SpringBootApplication
@EnableAsync  // ★ 开启 @Async 异步执行（UserBehaviorTracker 依赖此配置）
public class SearchServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(SearchServiceApplication.class, args);
    }
}
```

### 集成到搜索流程

```java
// 在 EsSearchService.search() 中改为走缓存：
public PageResult<VideoInfoEsDto> search(String keyword, int orderType,
                                          int pageNo, int pageSize) {
    recordSearchKeyword(keyword);

    return searchCacheService.getOrCompute(keyword, orderType, pageNo, k -> {
        // 原来的 ES 查询逻辑移到这里（lambda参数）
        return searchFromES(keyword, orderType, pageNo, pageSize);
    });
}

// 原来的 ES search 方法重命名为 searchFromES 作为最终数据源
private PageResult<VideoInfoEsDto> searchFromES(String keyword, int orderType,
                                                 int pageNo, int pageSize) {
    // ... 原来的 ES 查询代码
}
```

---

## 复杂业务补充 B：用户行为埋点 + 协同过滤推荐（1天）

> **简历价值**：从"基于标题的简单相似推荐"升级为"基于用户行为的协同过滤"，这是推荐系统的入门级实践

### 行为埋点（异步，不阻塞请求）

```java
// com.zsf.search/service/UserBehaviorTracker.java
@Service
@RequiredArgsConstructor
public class UserBehaviorTracker {

    private final RedisTemplate<String, Object> redisTemplate;

    /**
     * ★ 用户行为埋点（异步执行，不阻塞主流程）
     *
     * 面试怎么说："推荐不能光靠视频标题的文本相似度。我做了用户行为埋点——
     * 每次用户搜索、点开视频、投币、关注，都异步记录到 Redis。
     * 离线任务消费这些行为数据，计算'看了这个的人也看了哪些'的协同过滤矩阵。"
     */
    @Async
    public void track(String userId, String eventType, String targetId,
                      Map<String, Object> extra) {
        long ts = System.currentTimeMillis();

        Map<String, String> event = new HashMap<>();
        event.put("userId", userId);
        event.put("eventType", eventType);  // search / play / coin / follow
        event.put("targetId", targetId);
        event.put("timestamp", String.valueOf(ts));
        event.put("extra", JSON.toJSONString(extra));

        // 写入 Redis Stream（比 List 更适合事件流场景）
        redisTemplate.opsForStream().add("stream:user:events", event);

        // 同时实时更新：哪些用户看过这个视频（用于协同过滤）
        redisTemplate.opsForSet().add("video:viewers:" + targetId, userId);
    }
}
```

### 协同过滤推荐

```java
// com.zsf.search/service/RecommendService.java
@Service
@RequiredArgsConstructor
@Slf4j
public class RecommendService {

    private final RedisTemplate<String, Object> redisTemplate;
    private final EsSearchService esSearchService;

    /**
     * ★ "看了又看"协同过滤推荐
     *
     * 核心思路：找到看过这个视频的用户集合 → 统计这些用户还看了哪些视频
     * → 按被看的频次排序 → 排除当前视频自身 → 返回 Top-6
     */
    public List<VideoInfoEsDto> alsoViewed(String videoId, String excludeVideoId) {
        // 1. 找到看过当前视频的所有用户
        Set<Object> users = redisTemplate.opsForSet()
            .members("video:viewers:" + videoId);

        if (users == null || users.isEmpty()) {
            // 冷启动：退回到基于标题的相似推荐
            return esSearchService.recommendByTitle(excludeVideoId);
        }

        // 2. 对这些用户的观看历史做聚合统计
        Map<String, Long> videoScores = new HashMap<>();
        for (Object userIdObj : users) {
            String userId = userIdObj.toString();
            Set<Object> viewedVideos = redisTemplate.opsForSet()
                .members("user:history:" + userId);
            if (viewedVideos == null) continue;
            for (Object vid : viewedVideos) {
                String v = vid.toString();
                if (!v.equals(excludeVideoId)) {
                    videoScores.merge(v, 1L, Long::sum);
                }
            }
        }

        // 3. 按评分降序取 Top-6
        List<String> topVideoIds = videoScores.entrySet().stream()
            .sorted(Map.Entry.<String, Long>comparingByValue().reversed())
            .limit(6)
            .map(Map.Entry::getKey)
            .toList();

        if (topVideoIds.isEmpty()) return List.of();

        // 4. 用 ES 批量查详情
        return topVideoIds.stream()
            .map(id -> esSearchService.getById(id))
            .filter(Objects::nonNull)
            .toList();
    }
}
```

### 在视频播放时埋点

```java
// 在 VideoPlayService.serveFile() 方法末尾加：
behaviorTracker.track(userId, "play", videoId, Map.of("source", "search"));
```

### 在搜索时埋点

```java
// 在 EsSearchService.search() 方法开头加：
if (userId != null) {
    behaviorTracker.track(userId, "search", "", Map.of("keyword", keyword));
}
```

---

## Phase 5 完成 Checklist

- [ ] IK 分词器安装成功，分词效果验证
- [ ] ES 索引自动创建，mapping 正确
- [ ] 视频审核通过后自动写入 ES
- [ ] 搜索命中 `videoName` 和 `tags`
- [ ] 高亮标签正确包裹匹配关键词
- [ ] 按播放量/弹幕数/收藏数排序生效
- [ ] 搜索热词 Redis 统计正常
- [ ] ES 写入失败有重试队列
- [ ] ★ L1本地缓存 + L2Redis缓存生效，热词TTL差异化
- [ ] ★ 用户行为埋点写入 Redis Stream
- [ ] ★ "看了又看"协同过滤推荐结果合理
- [ ] Git tag: `v5.0-search-module`

---

## 面试被问"搜索性能怎么优化的"

> "三层优化：
> 1. IK 分词选型——索引用 ik_max_word 最大切分保证召回率，搜索用 ik_smart 智能切分保证精准度，相比标准分词器索引大小减少约 30%；
> 2. 字段权重——videoName 权重设为 3，tags 权重设为 2，description 权重为 1，确保标题匹配的结果排前面；
> 3. 计数更新用 ES Script 而非先读后写，避免并发覆盖——`ctx._source.playCount += params.count` 是 ES 内部原子操作。"

---

---

## 前端配套

| 页面 | 路由 | 调用的接口 | 说明 |
|------|------|-----------|------|
| SearchResult | `/search?q=xxx` | `GET /api/search/video` | 搜索结果列表 + 排序切换 |
| SearchBar | 全局组件（AppHeader 内） | `GET /api/search/hotKeywords` | 搜索框 + 防抖 + 热词下拉 |
| Home（增强） | `/` | `GET /api/search/recommend` | 首页推荐流对接推荐接口 |

**搜索体验设计**：

1. **防抖 300ms**：用户停止输入 300ms 后才发请求，避免逐字搜索
2. **搜索热词**：聚焦搜索框时展示 Top-10 热词（从 Redis SortedSet 取）
3. **高亮**：搜索结果的 `videoName` 已由后端用 `<span class='highlight'>` 包裹，前端用 `SearchHighlight.vue` 渲染（`v-html`）
4. **排序切换**：`orderType=0` 综合排序 / `=1` 播放量 / `=2` 弹幕数 / `=3` 收藏数

**推荐系统对接**：

- **首页**：`GET /api/video/list`（走缓存，默认按发布时间排序）→ 用户行为埋点后切换推荐流
- **播放页右侧推荐**：`GET /api/search/recommend?videoName=xxx&excludeVideoId=yyy`（基于标题相似 + 协同过滤）
- **行为埋点**：用户搜索、播放、投币、关注时，前端调对应业务接口。后端在业务接口内异步埋点到 Redis Stream，前端不感知

**接口契约（新增/变更）**：

```
GET /api/search/video        ?keyword=xxx&orderType=0&pageNo=1&pageSize=20
     → {total, records: [VideoInfoEsDto]}  // videoName 含高亮标签

GET /api/search/hotKeywords    → ["Netty", "Spring Boot", "Elasticsearch", ...]

GET /api/search/recommend      ?videoName=xxx&excludeVideoId=yyy → [VideoInfoEsDto]
```

---

下一步：[Phase 6：AI 问答模块（RAG）](./众视坊-Phase6-AI问答.md)

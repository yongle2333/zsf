# Phase 2：视频模块（基础功能）

> **工期**：微服务版 5-6 天 / 单体版 4-5 天
> **目标**：视频发布审核、M3U8播放、弹幕、评论、硬币
> **前置条件**：Phase 1 完成，用户模块可用

---

## 微服务版 vs 单体版差异

| 差异点 | 微服务版 | 单体版 |
|--------|----------|--------|
| 模块位置 | `zsf-video-service` 独立服务 | `com.zsf.module.video` 包 |
| 数据库 | 连接 `video_db` | 操作 `zhongshifang` 库 |
| 文件存储 | 本阶段先本地存储，Phase 4 迁 MinIO | 同 |
| 用户信息获取 | Feign 调用 user-service | 直接注入 UserMapper |
| 启动方式 | 单独启动 video-service | 只有一个应用 |

以下代码以**微服务版**为主，单体版差异部分会特别标注。

---

## 第1-2天：视频发布 + 审核

### 1.1 创建 video-service

目录结构：

```
zsf-video-service/
├── pom.xml
└── src/main/java/com/zsf/video/
    ├── VideoServiceApplication.java
    ├── controller/
    │   └── VideoController.java
    ├── service/
    │   └── VideoService.java
    ├── mapper/
    │   ├── VideoInfoMapper.java
    │   ├── VideoPostMapper.java
    │   └── VideoFileMapper.java
    ├── entity/
    │   ├── VideoInfo.java
    │   ├── VideoPost.java
    │   └── VideoFile.java
    └── dto/
        ├── VideoPublishDTO.java
        └── VideoAuditDTO.java
```

### 1.2 视频发布接口

```java
// VideoController.java
@RestController
@RequestMapping("/api/video")
@RequiredArgsConstructor
public class VideoController {

    private final VideoService videoService;

    /**
     * 发布视频（提交审核）
     * 微服务版：userId 从 Gateway 传过来的 Header 取
     * 单体版：从 JWT Token 解析
     */
    @PostMapping("/publish")
    public Result<?> publish(@RequestHeader("X-User-Id") String userId,
                             @Valid @RequestBody VideoPublishDTO dto) {
        String videoId = videoService.publish(userId, dto);
        return Result.ok(Map.of("videoId", videoId));
    }

    /**
     * 审核视频（管理员或自动审核）
     */
    @PostMapping("/audit")
    public Result<?> audit(@RequestHeader("X-User-Id") String auditorId,
                           @Valid @RequestBody VideoAuditDTO dto) {
        videoService.audit(dto.getVideoId(), dto.getStatus(), dto.getReason());
        return Result.ok();
    }

    /**
     * 获取视频列表（首页推荐）
     */
    @GetMapping("/list")
    public Result<?> list(@RequestParam(defaultValue = "1") int pageNo,
                          @RequestParam(defaultValue = "20") int pageSize) {
        return Result.ok(videoService.listVideos(pageNo, pageSize));
    }

    /**
     * 获取视频详情
     */
    @GetMapping("/detail/{videoId}")
    public Result<?> detail(@PathVariable String videoId) {
        return Result.ok(videoService.getDetail(videoId));
    }
}
```

### 1.3 VideoService 核心逻辑

```java
@Service
@RequiredArgsConstructor
public class VideoService {

    private final VideoInfoMapper videoInfoMapper;
    private final VideoPostMapper videoPostMapper;
    private final VideoFileMapper videoFileMapper;

    /**
     * 发布视频 → 写入审核表，审核通过后才写入正式表
     */
    @Transactional(rollbackFor = Exception.class)
    public String publish(String userId, VideoPublishDTO dto) {
        String videoId = SnowflakeUtil.nextIdStr();

        VideoPost post = new VideoPost();
        post.setVideoId(videoId);
        post.setUserId(userId);
        post.setVideoName(dto.getVideoName());
        post.setDescription(dto.getDescription());
        post.setTags(dto.getTags());
        post.setStatus(1); // 待审核
        videoPostMapper.insert(post);

        return videoId;
    }

    /**
     * 审核通过 → 写入视频正式表
     * 面试考点：这里怎么保证数据库和 ES 的一致性？
     * 回答：先写数据库，成功后再写 ES。在同一个方法里加 @Transactional，
     * 数据库失败直接回滚不会写 ES；ES 写入失败可以重试。
     */
    @Transactional(rollbackFor = Exception.class)
    public void audit(String videoId, Integer status, String reason) {
        // 1. 更新审核表状态
        VideoPost post = videoPostMapper.selectById(videoId);
        if (post == null || post.getStatus() != 1) {
            throw new BusinessException("视频状态异常");
        }

        post.setStatus(status);
        videoPostMapper.updateById(post);

        // 2. 审核不通过直接返回
        if (status != 2) {
            return;
        }

        // 3. 审核通过 → 写入正式表
        VideoInfo videoInfo = new VideoInfo();
        BeanUtil.copyProperties(post, videoInfo);
        videoInfo.setStatus(2); // 已发布
        videoInfoMapper.insert(videoInfo);

        // 4. 同步到 ES（Phase 5 再加，这里先留空）
        // esSearchComponent.saveDoc(videoInfo);
    }

    public PageResult<VideoInfo> listVideos(int pageNo, int pageSize) {
        LambdaQueryWrapper<VideoInfo> wrapper = new LambdaQueryWrapper<>();
        wrapper.eq(VideoInfo::getStatus, 2)
               .orderByDesc(VideoInfo::getCreateTime);

        Page<VideoInfo> page = new Page<>(pageNo, pageSize);
        videoInfoMapper.selectPage(page, wrapper);

        return new PageResult<>(page.getTotal(), page.getRecords());
    }

    public VideoInfo getDetail(String videoId) {
        VideoInfo video = videoInfoMapper.selectById(videoId);
        if (video == null || video.getStatus() != 2) {
            throw new BusinessException("视频不存在或已下架");
        }
        return video;
    }
}
```

### 1.4 单体版差异

```java
// 单体版：不需要从 Header 取 userId，直接从 JWT 解析
@PostMapping("/publish")
public Result<?> publish(@RequestAttribute("userId") String userId,  // JWT 拦截器注入
                         @Valid @RequestBody VideoPublishDTO dto) {
    // 其余逻辑完全一样
}

// 单体版：不需要 Feign 调用，直接注入
@Autowired
private UserInfoMapper userInfoMapper;  // 直接查 user_info 表
```

---

## 第3-4天：视频播放 + M3U8

### 2.1 视频播放原理

```
用户请求播放 → 返回 .m3u8 索引文件 → 浏览器按索引逐段请求 .ts 分片

为什么用 M3U8（HLS）而不是直接返回 MP4？
1. 拖动进度条只需加载对应 .ts 分片，不用加载整个视频
2. 可以根据网络自适应码率
3. .ts 分片天然支持 CDN 缓存
```

### 2.2 视频播放接口

```java
// VideoPlayController.java
@RestController
@RequestMapping("/api/video")
@RequiredArgsConstructor
public class VideoPlayController {

    private final VideoPlayService videoPlayService;

    /**
     * 获取视频资源（M3U8 或 ts 分片）
     * 这个接口同时完成：返回文件 + 记录播放量 + 处理在线人数
     */
    @GetMapping("/resource/{fileId}")
    public void getResource(@PathVariable String fileId,
                            HttpServletResponse response) {
        videoPlayService.serveFile(fileId, response);
    }

    /**
     * 上报在线观看（前端每 5-8 秒轮询一次）
     */
    @PostMapping("/reportOnline")
    public Result<?> reportOnline(@RequestParam String fileId,
                                  @RequestParam String deviceId) {
        int count = videoPlayService.reportOnline(fileId, deviceId);
        return Result.ok(count);
    }
}
```

### 2.3 播放量统计 —— 异步队列

```java
@Service
@RequiredArgsConstructor
@Slf4j
public class VideoPlayService {

    private final VideoFileMapper videoFileMapper;
    private final RedisTemplate<String, Object> redisTemplate;

    /** 返回视频文件（当前阶段：本地文件；Phase 4 改为 MinIO） */
    public void serveFile(String fileId, HttpServletResponse response) {
        VideoFile videoFile = videoFileMapper.selectById(fileId);
        if (videoFile == null) {
            throw new BusinessException("文件不存在");
        }

        // 读取本地文件并写入 response
        File file = new File(videoFile.getFilePath());
        if (!file.exists()) {
            throw new BusinessException("文件未找到");
        }

        response.setContentType("application/vnd.apple.mpegurl");
        try (FileInputStream fis = new FileInputStream(file);
             OutputStream os = response.getOutputStream()) {
            fis.transferTo(os);
        } catch (IOException e) {
            throw new BusinessException("文件读取失败");
        }

        // 异步记录播放量（不阻塞当前请求）
        recordPlay(videoFile.getVideoId());
    }

    /**
     * 播放量入 Redis 队列，异步消费写入数据库
     * 面试考点：为什么不直接 update play_count + 1？
     * 回答：高并发下直接 update 会导致行锁竞争。
     * 用 Redis List 做缓冲，异步批量消费，解耦播放请求和数据库写入。
     */
    private void recordPlay(String videoId) {
        redisTemplate.opsForList().leftPush("queue:video:play", videoId);
    }

    // ===== 在线人数统计 =====

    /**
     * 用户上报在线 → 刷新 Redis Key
     * 思路：每个设备一个 Key（8秒过期），一个总计数器（10秒过期）
     */
    public int reportOnline(String fileId, String deviceId) {
        String userKey = "online:user:" + fileId + ":" + deviceId;
        String countKey = "online:count:" + fileId;

        if (Boolean.FALSE.equals(redisTemplate.hasKey(userKey))) {
            // 新在线用户：设置用户标记 + 计数器 +1
            redisTemplate.opsForValue().set(userKey, "1", 8, TimeUnit.SECONDS);
            Long count = redisTemplate.opsForValue().increment(countKey);
            redisTemplate.expire(countKey, 10, TimeUnit.SECONDS);
            return count != null ? count.intValue() : 1;
        }

        // 已有记录：续期
        redisTemplate.expire(userKey, 8, TimeUnit.SECONDS);
        redisTemplate.expire(countKey, 10, TimeUnit.SECONDS);
        Object count = redisTemplate.opsForValue().get(countKey);
        return count != null ? Integer.parseInt(count.toString()) : 1;
    }
}
```

### 2.4 异步消费播放量

```java
@Component
@Slf4j
@RequiredArgsConstructor
public class VideoPlayConsumer {

    private final VideoInfoMapper videoInfoMapper;
    private final RedisTemplate<String, Object> redisTemplate;
    private final ThreadPoolExecutor executor = new ThreadPoolExecutor(
        2, 4, 60, TimeUnit.SECONDS,
        new LinkedBlockingQueue<>(1000)
    );

    @PostConstruct
    public void startConsume() {
        executor.execute(() -> {
            while (true) {
                try {
                    Object videoId = redisTemplate.opsForList()
                        .rightPop("queue:video:play", 3, TimeUnit.SECONDS);
                    if (videoId == null) continue;

                    // 批量更新播放量（每积累10条或间隔5秒）
                    // 简化版：单条更新
                    VideoInfo video = videoInfoMapper.selectById(videoId.toString());
                    if (video != null) {
                        video.setPlayCount(video.getPlayCount() + 1);
                        videoInfoMapper.updateById(video);
                    }
                } catch (Exception e) {
                    log.error("消费播放量失败", e);
                }
            }
        });
    }
}
```

---

## 第5-6天：弹幕 + 评论 + 硬币

### 3.1 弹幕接口

```java
// DanmuController.java
@RestController
@RequestMapping("/api/video/danmu")
@RequiredArgsConstructor
public class DanmuController {

    private final DanmuService danmuService;

    /**
     * 发送弹幕
     */
    @PostMapping("/send")
    public Result<?> send(@RequestHeader("X-User-Id") String userId,
                          @Valid @RequestBody DanmuSendDTO dto) {
        danmuService.send(userId, dto);
        return Result.ok();
    }

    /**
     * 获取视频某时间段的弹幕
     * 前端在播放器 timeupdate 事件中调用，按视频时间点分段拉取
     */
    @GetMapping("/list/{videoId}")
    public Result<?> list(@PathVariable String videoId,
                          @RequestParam int startTime,
                          @RequestParam int endTime) {
        return Result.ok(danmuService.listByTimeRange(videoId, startTime, endTime));
    }
}
```

```java
@Service
@RequiredArgsConstructor
public class DanmuService {

    private final DanmuMapper danmuMapper;
    private final VideoInfoMapper videoInfoMapper;

    public void send(String userId, DanmuSendDTO dto) {
        Danmu danmu = new Danmu();
        danmu.setDanmuId(SnowflakeUtil.nextIdStr());
        danmu.setVideoId(dto.getVideoId());
        danmu.setUserId(userId);
        danmu.setContent(dto.getContent());
        danmu.setVideoTime(dto.getVideoTime());
        danmu.setColor(dto.getColor());
        danmuMapper.insert(danmu);

        // 异步更新弹幕数（生产环境用 MQ）
        VideoInfo video = videoInfoMapper.selectById(dto.getVideoId());
        video.setDanmuCount(video.getDanmuCount() + 1);
        videoInfoMapper.updateById(video);
    }

    public List<Danmu> listByTimeRange(String videoId, int startTime, int endTime) {
        return danmuMapper.selectList(
            new LambdaQueryWrapper<Danmu>()
                .eq(Danmu::getVideoId, videoId)
                .between(Danmu::getVideoTime, startTime, endTime)
                .orderByAsc(Danmu::getVideoTime)
        );
    }
}
```

### 3.2 评论接口（支持楼中楼回复）

```java
// CommentController.java
@RestController
@RequestMapping("/api/video/comment")
@RequiredArgsConstructor
public class CommentController {

    private final CommentService commentService;

    @PostMapping("/send")
    public Result<?> send(@RequestHeader("X-User-Id") String userId,
                          @Valid @RequestBody CommentSendDTO dto) {
        return Result.ok(commentService.send(userId, dto));
    }

    /**
     * 获取视频评论列表
     * @param parentId null=查一级评论，传值=查该评论的回复
     */
    @GetMapping("/list/{videoId}")
    public Result<?> list(@PathVariable String videoId,
                          @RequestParam(required = false) String parentId,
                          @RequestParam(defaultValue = "1") int pageNo) {
        return Result.ok(commentService.listComments(videoId, parentId, pageNo));
    }
}
```

```java
@Service
@RequiredArgsConstructor
public class CommentService {

    private final CommentMapper commentMapper;

    public Comment send(String userId, CommentSendDTO dto) {
        Comment comment = new Comment();
        comment.setCommentId(SnowflakeUtil.nextIdStr());
        comment.setVideoId(dto.getVideoId());
        comment.setUserId(userId);
        comment.setContent(dto.getContent());
        comment.setParentId(dto.getParentId());    // null = 一级评论
        comment.setReplyUserId(dto.getReplyUserId()); // 被回复的人
        commentMapper.insert(comment);
        return comment;
    }

    public PageResult<CommentVO> listComments(String videoId, String parentId, int pageNo) {
        LambdaQueryWrapper<Comment> wrapper = new LambdaQueryWrapper<>();
        wrapper.eq(Comment::getVideoId, videoId);
        if (parentId == null) {
            wrapper.isNull(Comment::getParentId);  // 只查一级评论
        } else {
            wrapper.eq(Comment::getParentId, parentId);
        }
        wrapper.orderByDesc(Comment::getCreateTime);

        Page<Comment> page = new Page<>(pageNo, 10);
        commentMapper.selectPage(page, wrapper);

        // TODO: 补全用户信息（微服务版通过 Feign 查用户昵称头像）
        return new PageResult<>(page.getTotal(), page.getRecords());
    }
}
```

### 3.3 硬币功能

```java
// CoinController.java
@PostMapping("/coin")
public Result<?> coin(@RequestHeader("X-User-Id") String userId,
                      @RequestParam String videoId,
                      @RequestParam(defaultValue = "1") int count) {
    coinService.coin(userId, videoId, count);
    return Result.ok();
}
```

```java
@Service
@RequiredArgsConstructor
public class CoinService {

    private final CoinRecordMapper coinRecordMapper;
    private final VideoInfoMapper videoInfoMapper;

    @Transactional(rollbackFor = Exception.class)
    public void coin(String userId, String videoId, int count) {
        // 检查是否已经投过币（一个用户对一个视频只能投一次）
        Long exists = coinRecordMapper.selectCount(
            new LambdaQueryWrapper<CoinRecord>()
                .eq(CoinRecord::getUserId, userId)
                .eq(CoinRecord::getVideoId, videoId)
        );
        if (exists > 0) {
            throw new BusinessException("已经投过币了");
        }

        // 记录
        CoinRecord record = new CoinRecord();
        record.setUserId(userId);
        record.setVideoId(videoId);
        record.setCoinCount(count);
        coinRecordMapper.insert(record);

        // 更新视频硬币数
        VideoInfo video = videoInfoMapper.selectById(videoId);
        video.setCoinCount(video.getCoinCount() + count);
        videoInfoMapper.updateById(video);
    }
}
```

---

## 复杂业务补充 A：内容风控三级流水线（1天）

> **简历价值**：审核不是改个状态，是机审+人审的多环节流水线，中间件综合运用（DFA算法 + 第三方API + WebSocket实时通知）

### 完整审核链路

```
用户上传视频
     │
     ▼
┌──────────────┐
│ ① 机审-文本   │ ← 标题+描述 敏感词检测（DFA有穷状态机算法）
│  命中 → 拒绝   │
└──────┬───────┘
       │ 通过
       ▼
┌──────────────┐
│ ② 机审-图片   │ ← 封面OCR + 色情暴力识别（调第三方API）
│  命中 → 拒绝   │
└──────┬───────┘
       │ 通过
       ▼
┌──────────────┐
│ ③ 人审-分桶   │ ← 按视频标签分桶（游戏/科技/生活），不同审核员负责不同桶
│  高风险→优先   │
└──────┬───────┘
       │
       ▼
┌──────────────┐
│ ④ 审核结果通知 │ ← WebSocket 实时推送给UP主
└──────────────┘
```

### DFA 敏感词过滤器

```java
// com.zsf.video/moderation/SensitiveWordFilter.java
@Component
public class SensitiveWordFilter {

    // DFA 状态机：存储敏感词树（内存结构，毫秒级匹配）
    private final Map<Character, Map<Character, Object>> sensitiveWordMap = new HashMap<>();

    @PostConstruct
    public void init() {
        // 从数据库/配置文件加载敏感词库，构建 DFA 树
        List<String> words = loadSensitiveWords();
        for (String word : words) {
            Map<Character, Object> current = sensitiveWordMap;
            for (char c : word.toCharArray()) {
                current = (Map<Character, Object>) current.computeIfAbsent(c, k -> new HashMap<Character, Object>());
            }
            current.put('▼', null); // 结束标记
        }
    }

    /**
     * 检测文本中的敏感词，返回命中的词列表
     * 时间复杂度 O(n)，n = 文本长度（最坏为 n × 敏感词树深度，实际极快）
     */
    public Set<String> scan(String text) {
        Set<String> result = new HashSet<>();
        for (int i = 0; i < text.length(); i++) {
            Map<Character, Object> current = sensitiveWordMap;
            for (int j = i; j < text.length(); j++) {
                current = (Map<Character, Object>) current.get(text.charAt(j));
                if (current == null) break;
                if (current.containsKey('▼')) {
                    result.add(text.substring(i, j + 1));
                }
            }
        }
        return result;
    }

    private List<String> loadSensitiveWords() {
        // 实际从数据库或文件加载
        return List.of("敏感词示例1", "敏感词示例2");
    }
}
```

### 审核流水线 Service

```java
// com.zsf.video/service/ModerationPipelineService.java
@Service
@RequiredArgsConstructor
@Slf4j
public class ModerationPipelineService {

    private final SensitiveWordFilter textFilter;
    private final VideoPostMapper videoPostMapper;
    private final RedissonClient redissonClient; // ★ 通过RTopic发通知，chat-service订阅后投递

    /**
     * 三级审核流水线
     * 面试怎么说："不是简单的改个状态。机审两道——DFA文本检测+第三方图片API，
     * 都过了才进人工。人审按标签分桶路由，审核结果通过Redisson RTopic广播，
     * chat-service订阅后通过Netty推给UP主。"
     */
    public ModerationResult execute(String videoId) {
        VideoPost post = videoPostMapper.selectById(videoId);

        // ===== 第①道：DFA文本机审 =====
        Set<String> hitWords = textFilter.scan(post.getVideoName() + post.getDescription());
        if (!hitWords.isEmpty()) {
            return reject(post, "命中敏感词：" + String.join(",", hitWords));
        }

        // ===== 第②道：图片机审（调第三方API）=====
        // ImageModerationResult imgResult = thirdPartyApi.scan(post.getVideoCover());
        // if (imgResult.isViolation()) {
        //     return reject(post, "封面违规：" + imgResult.getReason());
        // }

        // ===== 第③道：进入人审队列（按标签分桶）=====
        String bucket = getModerationBucket(post.getTags());
        post.setStatus(3); // 3=待人工审核
        post.setModerationBucket(bucket);
        videoPostMapper.updateById(post);

        // WebSocket 推送到对应审核组
        notifyModerator(bucket, post);

        return ModerationResult.pending("已进入人工审核队列");
    }

    /** 按视频标签路由到不同审核桶 */
    private String getModerationBucket(String tags) {
        if (tags == null) return "default";
        if (tags.contains("游戏")) return "game";
        if (tags.contains("科技") || tags.contains("编程")) return "tech";
        if (tags.contains("生活")) return "lifestyle";
        return "default";
    }

    private static final String NOTIFY_TOPIC = "notification:topic";

    private void notifyModerator(String bucket, VideoPost post) {
        // ★ 通过 Redisson RTopic 广播审核通知，chat-service 订阅后推送给对应审核员
        NotificationDto notify = new NotificationDto();
        notify.setType("MODERATION_NEW");
        notify.setTarget("moderation_bucket:" + bucket);
        notify.setData(Map.of("videoId", post.getVideoId(), "title", post.getVideoName()));
        redissonClient.getTopic(NOTIFY_TOPIC).publish(notify);
    }

    private ModerationResult reject(VideoPost post, String reason) {
        post.setStatus(4); // 4=机审拒绝
        videoPostMapper.updateById(post);
        // ★ 通过 RTopic 广播审核结果，chat-service 订阅后推给 UP主
        NotificationDto notify = new NotificationDto();
        notify.setType("AUDIT_RESULT");
        notify.setTarget("user:" + post.getUserId());
        notify.setData(Map.of("videoId", post.getVideoId(), "status", "rejected", "reason", reason));
        redissonClient.getTopic(NOTIFY_TOPIC).publish(notify);
        return ModerationResult.rejected(reason);
    }
}
```

**面试怎么说**：

> "视频审核我设计了一个三级风控流水线。第一道 DFA 敏感词检测——用的是有穷状态机算法，把敏感词库构建成树形结构，扫描文本时 O(n) 就能找出所有命中词，毫秒级完成。第二道调第三方图片识别 API 做封面审核。两道机审都过了才进人工，按视频标签分桶路由给不同领域的审核员，审核结果通过 Redisson RTopic 广播——chat-service 订阅后通过 Netty 实时推送给 UP主。"


---

## 复杂业务补充 B：UP主数据看板（0.5天）

> **简历价值**：不是简单 COUNT 查询，涉及多时间维度聚合、实时/准实时/离线三种数据处理策略

```java
// com.zsf.video/service/CreatorDashboardService.java
@Service
@RequiredArgsConstructor
@Slf4j
public class CreatorDashboardService {

    private final VideoInfoMapper videoInfoMapper;
    private final StringRedisTemplate redisTemplate;

    /**
     * UP主数据看板 —— 多维度聚合
     *
     * 面试怎么说："数据分三路处理——
     * 实时数据查 Redis（在线人数、今日新增），
     * 准实时数据走 Redis 计数器（每30秒批量落库），
     * 历史汇总走 MySQL 汇总表（凌晨定时跑批）。
     * 这样既不拖慢实时查询，又能看历史趋势。"
     */
    public CreatorDashboardVO getOverview(String userId) {
        CreatorDashboardVO vo = new CreatorDashboardVO();

        // ===== 实时数据（Redis）=====
        vo.setCurrentViewers(getCurrentViewers(userId));

        // ===== 准实时（Redis Hash 计数器）=====
        Map<Object, Object> data = redisTemplate.opsForHash().entries("dashboard:" + userId);
        vo.setTodayViews(toInt(data, "views"));
        vo.setTodayDanmu(toInt(data, "danmu"));
        vo.setTodayCoins(toInt(data, "coins"));

        // ===== 历史汇总（MySQL）=====
        CreatorStats stats = creatorStatsMapper.selectByUserId(userId);
        vo.setTotalViews(stats.getTotalViews());
        vo.setTotalFans(stats.getFansCount());
        vo.setTotalVideos(stats.getVideoCount());
        vo.setAvgPlayDuration(stats.getAvgPlayDuration());

        // ===== 近7天趋势（Redis SortedSet，score=日期）=====
        vo.setViewsTrend(getTrend("trend:views:" + userId, 7));
        vo.setFansTrend(getTrend("trend:fans:" + userId, 7));

        return vo;
    }

    /** 聚合该UP主所有视频的当前在线人数 */
    private int getCurrentViewers(String userId) {
        List<String> videoIds = videoInfoMapper.selectVideoIdsByUserId(userId);
        int total = 0;
        for (String vid : videoIds) {
            Object count = redisTemplate.opsForValue().get("online:count:" + vid);
            if (count != null) total += Integer.parseInt(count.toString());
        }
        return total;
    }

    private List<Integer> getTrend(String key, int days) {
        Set<ZSetOperations.TypedTuple<String>> set = redisTemplate.opsForZSet()
            .rangeWithScores(key, 0, days - 1);
        if (set == null) return List.of();
        return set.stream()
            .map(t -> t.getScore() != null ? t.getScore().intValue() : 0)
            .collect(Collectors.toList());
    }
}
```

---

## 复杂业务补充 C：视频合集 + 拖拽排序（0.5天）

> **简历价值**：合集的拖拽排序涉及批量更新策略，不是简单的外键关联

### 建表

```sql
-- 合集表
DROP TABLE IF EXISTS video_playlist;
CREATE TABLE video_playlist (
    playlist_id     VARCHAR(20)     NOT NULL PRIMARY KEY,
    user_id         VARCHAR(20)     NOT NULL,
    playlist_name   VARCHAR(200)    NOT NULL,
    cover           VARCHAR(500),
    description     TEXT,
    video_count     INT             DEFAULT 0,
    total_views     INT             DEFAULT 0,
    status          TINYINT         DEFAULT 1 COMMENT '0=已删除 1=公开 2=私密',
    create_time     DATETIME        DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_user (user_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 合集-视频关联表（带排序权重）
DROP TABLE IF EXISTS playlist_video;
CREATE TABLE playlist_video (
    id              BIGINT          AUTO_INCREMENT PRIMARY KEY,
    playlist_id     VARCHAR(20)     NOT NULL,
    video_id        VARCHAR(20)     NOT NULL,
    position        INT             NOT NULL COMMENT '排序位置',
    UNIQUE KEY uk_pl_video (playlist_id, video_id),
    INDEX idx_position (playlist_id, position)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
```

### 拖拽排序核心逻辑

```java
// com.zsf.video/service/PlaylistService.java
@Service
@RequiredArgsConstructor
public class PlaylistService {

    private final PlaylistVideoMapper playlistVideoMapper;

    /**
     * ★ 拖拽排序：一条 SQL 搞定批量移动
     *
     * 场景：UP主把第15个视频拖到第3个位置
     * 需要把 3~14 全部后移一位，再把目标视频放到第3位
     *
     * 面试怎么说："合集的拖拽排序我用的是一条 UPDATE ... SET position = position ± 1 
     * WHERE position BETWEEN ... 来批量位移，避免在循环里逐条update。
     * 正向移动（后移）和反向移动（前移）两个方向分别处理。"
     */
    @Transactional(rollbackFor = Exception.class)
    public void moveVideo(String playlistId, String videoId, int fromPos, int toPos) {
        if (fromPos == toPos) return;

        if (fromPos < toPos) {
            // 向后拖：fromPos+1 ~ toPos 的都往前挪一位
            playlistVideoMapper.shiftDown(playlistId, fromPos + 1, toPos);
        } else {
            // 向前拖：toPos ~ fromPos-1 的都往后挪一位
            playlistVideoMapper.shiftUp(playlistId, toPos, fromPos - 1);
        }

        // 目标视频放到新位置
        playlistVideoMapper.updatePosition(playlistId, videoId, toPos);
    }
}
```

```xml
<!-- PlaylistVideoMapper.xml -->
<update id="shiftDown">
    UPDATE playlist_video 
    SET position = position - 1 
    WHERE playlist_id = #{playlistId} 
      AND position BETWEEN #{startPos} AND #{endPos}
</update>

<update id="shiftUp">
    UPDATE playlist_video 
    SET position = position + 1 
    WHERE playlist_id = #{playlistId} 
      AND position BETWEEN #{startPos} AND #{endPos}
</update>
```

---

## Phase 2 完成 Checklist

- [ ] 发布视频 → 审核通过 → 能在列表看到
- [ ] 视频详情能返回完整信息
- [ ] 弹幕发送成功，能按时间段查询
- [ ] 一级评论 + 楼中楼回复正常
- [ ] 投币接口幂等（重复投币返回错误）
- [ ] 播放量异步统计跑通（Redis 队列 + 消费者）
- [ ] 在线人数上报正常（Redis Key 过期自动减）
- [ ] ★ DFA敏感词检测生效，命中词自动拒绝
- [ ] ★ 人审按标签分桶路由正常
- [ ] ★ UP主数据看板三路数据聚合正确
- [ ] ★ 合集拖拽排序批量更新正常
- [ ] Git tag: `v2.0-video-module`

---

## 前端配套

| 页面 | 路由 | 调用的接口 | 说明 |
|------|------|-----------|------|
| Home | `/` | `GET /api/video/list` | 视频瀑布流，VideoCard 组件展示缩略卡片 |
| VideoDetail | `/video/:id` | `GET /api/video/detail/:id` | **核心页面**，播放器 + 弹幕 + 评论 + 投币 |
| Upload | `/upload` | 见下方上传流程 | 仅表单提交（分片上传在 Phase 4） |
| CreatorDashboard | `/dashboard` | 内部接口 | UP 主数据看板 |

**VideoDetail.vue 组件树**：

```
VideoDetail.vue
├── VideoPlayer.vue            ← DPlayer + hls.js 加载 M3U8
│   ├── DanmuLayer.vue         ← 弹幕渲染层（CSS overlay / canvas）
│   └── DanmuInput.vue         ← 弹幕输入框（颜色 + 位置选择）
├── 视频信息区
│   ├── FollowButton.vue       ← 关注/取关 UP 主
│   └── CoinButton.vue         ← 投币（一个视频一个用户只能投一次）
└── CommentSection.vue
    ├── 一级评论列表
    └── 楼中楼回复（parent_id 非空时显示）
```

**弹幕收发流程**：
1. VideoPlayer 监听 `timeupdate` 事件 → 当前播放时间 `t`
2. `DanmuLayer.vue` 调 `GET /api/video/danmu/list/:videoId?startTime=t-1&endTime=t+5`（按时间段分段拉取）
3. `DanmuInput.vue` 发送 → `POST /api/video/danmu/send` → 弹幕前端即时显示（乐观更新）
4. 弹幕用 CSS overlay 渲染在播放器上方，支持 `scroll`/`top`/`bottom` 三种位置

**评论收发**：
- 一级评论调 `GET /api/video/comment/list/:videoId`（`parentId` 不传）
- 楼中楼回复调 `GET /api/video/comment/list/:videoId?parentId=xxx`
- 回复某人时 `replyUserId` 传被回复者的 ID

**接口契约**（新增）：

```
POST /api/video/publish                  {videoName, description, tags} → {videoId}
GET  /api/video/list                     ?pageNo=1&pageSize=20 → {total, records: [VideoInfo]}
GET  /api/video/detail/:videoId          → VideoInfo (含全字段)
GET  /api/video/resource/:fileId         → 文件流（.m3u8 或 .ts 分片）
POST /api/video/reportOnline             {fileId, deviceId} → 当前在线人数
GET  /api/video/danmu/list/:videoId      ?startTime=0&endTime=5 → [Danmu]
POST /api/video/danmu/send               {videoId, content, videoTime, color, position}
GET  /api/video/comment/list/:videoId    ?parentId=xxx&pageNo=1 → {total, records: [Comment]}
POST /api/video/comment/send             {videoId, content, parentId?, replyUserId?}
POST /api/video/coin                     {videoId, count} → void（重复投返回错误）
```

> **注意**：视频上传的分片接口（checkFile/checkChunk/uploadChunk/mergeChunks）在 Phase 4 对接前端，本阶段先以完整文件上传或表单 mock。

---

## Phase 2 → Phase 3 的衔接

Phase 2 的视频模块还缺少：
- MinIO 分片上传（现在是本地存储）
- FFmpeg 转码（还没有处理视频格式）
- XXL-JOB 调度转码
- **视频推荐（基于 ES 文本相似 + 用户行为协同过滤，在 Phase 5 实现）**

这些全部在 **Phase 4**（存储与转码）和 **Phase 5**（搜索与推荐）集中处理，先让基础功能跑起来。

下一步：[Phase 3：聊天模块（Netty）](./众视坊-Phase3-聊天模块.md)

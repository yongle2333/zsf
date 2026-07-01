# Phase 4：视频强化（MinIO + FFmpeg + XXL-JOB）

> **工期**：3-4 天
> **目标**：MinIO 分片上传 + 断点续传 + MD5 秒传、FFmpeg 视频转码、XXL-JOB 分布式调度 + 双重锁

---

## 为什么 Phase 2 不直接做这些？

Phase 2 用本地文件存储是为了**快速跑通业务流程**。现在基础功能都有了，再把存储和转码换成生产级方案。面试时也是一个加分叙事："第一版用本地存储快速验证，第二版迁到 MinIO 实现分布式存储。"

---

## 第1-2天：MinIO 分片上传 + 断点续传 + MD5 秒传

### 1.1 MinIO 配置

```yaml
# application.yml 中追加
minio:
  endpoint: http://localhost:9000
  access-key: minioadmin
  secret-key: minioadmin
  bucket-video: video       # 视频桶
  bucket-image: image       # 图片/封面桶
```

```java
// com.zsf.video.config.MinioConfig.java
@Configuration
public class MinioConfig {

    @Value("${minio.endpoint}")
    private String endpoint;

    @Value("${minio.access-key}")
    private String accessKey;

    @Value("${minio.secret-key}")
    private String secretKey;

    @Bean
    public MinioClient minioClient() {
        return MinioClient.builder()
            .endpoint(endpoint)
            .credentials(accessKey, secretKey)
            .build();
    }

    @Bean
    public String videoBucket(@Value("${minio.bucket-video}") String bucket,
                              MinioClient client) throws Exception {
        boolean exists = client.bucketExists(
            BucketExistsArgs.builder().bucket(bucket).build()
        );
        if (!exists) {
            client.makeBucket(MakeBucketArgs.builder().bucket(bucket).build());
        }
        return bucket;
    }
}
```

### 1.2 分片上传流程

```
前端                                   后端                         MinIO
 │                                      │                            │
 │ 1. 计算文件MD5                       │                            │
 │ 2. POST /checkFile?md5=xxx          │                            │
 │    ──────────────────────────────→  │ 查 media_files 表          │
 │    ←──────────────────────────────  │ {exist: false}             │
 │                                      │                            │
 │ 3. 分片（每片5MB）                    │                            │
 │    POST /checkChunk?md5=xxx&chunk=0 │                            │
 │    ──────────────────────────────→  │                            │
 │    ←──────────────────────────────  │ {exist: false}             │
 │                                      │                            │
 │    POST /uploadChunk (multipart)    │                            │
 │    ──────────────────────────────→  │ uploadObject(chunk/0) ───→ │
 │    ←──────────────────────────────  │                            │
 │    ... (重复所有分片) ...            │                            │
 │                                      │                            │
 │ 4. POST /mergeChunks               │                            │
 │    ──────────────────────────────→  │ composeObject(分片列表) ──→ │
 │                                      │ 校验合并后MD5              │
 │                                      │ 存 media_files 表          │
 │    ←──────────────────────────────  │ {success: true, url: ...}  │
```

### 1.3 后端代码

```java
// VideoUploadController.java
@RestController
@RequestMapping("/api/video/upload")
@RequiredArgsConstructor
public class VideoUploadController {

    private final MediaFileService mediaFileService;

    /**
     * ★ 秒传检测：根据文件 MD5 查是否已上传过
     */
    @PostMapping("/checkFile")
    public Result<?> checkFile(@RequestParam String fileMd5) {
        boolean exists = mediaFileService.checkFileExists(fileMd5);
        return Result.ok(Map.of("exist", exists));
    }

    /**
     * 检查某个分片是否已上传
     */
    @PostMapping("/checkChunk")
    public Result<?> checkChunk(@RequestParam String fileMd5,
                                @RequestParam int chunk) {
        boolean exists = mediaFileService.checkChunkExists(fileMd5, chunk);
        return Result.ok(Map.of("exist", exists));
    }

    /**
     * 上传分片文件
     */
    @PostMapping("/uploadChunk")
    public Result<?> uploadChunk(@RequestParam("file") MultipartFile file,
                                 @RequestParam String fileMd5,
                                 @RequestParam int chunk) throws Exception {
        // 保存到临时文件
        File tempFile = File.createTempFile("minio", ".tmp");
        file.transferTo(tempFile);

        try {
            mediaFileService.uploadChunk(fileMd5, chunk, tempFile.getAbsolutePath());
            return Result.ok();
        } finally {
            tempFile.delete();
        }
    }

    /**
     * 合并分片
     */
    @PostMapping("/mergeChunks")
    public Result<?> mergeChunks(@RequestParam String fileMd5,
                                 @RequestParam String fileName,
                                 @RequestParam int chunkTotal) {
        String url = mediaFileService.mergeChunks(fileMd5, fileName, chunkTotal);
        return Result.ok(Map.of("url", url));
    }
}
```

```java
// MediaFileService.java
@Service
@Slf4j
@RequiredArgsConstructor
public class MediaFileService {

    private final MinioClient minioClient;
    private final MediaFilesMapper mediaFilesMapper;
    private final MediaProcessMapper mediaProcessMapper;

    @Value("${minio.bucket-video}")
    private String bucketVideo;

    /** 秒传检测 */
    public boolean checkFileExists(String fileMd5) {
        MediaFiles mediaFile = mediaFilesMapper.selectById(fileMd5);
        if (mediaFile == null) return false;

        // 数据库有记录，再确认 MinIO 里确实存在
        try {
            minioClient.statObject(StatObjectArgs.builder()
                .bucket(mediaFile.getBucket())
                .object(mediaFile.getFilePath())
                .build());
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    /** 检查分片是否已上传 */
    public boolean checkChunkExists(String fileMd5, int chunk) {
        String chunkPath = getChunkPath(fileMd5) + chunk;
        try {
            minioClient.statObject(StatObjectArgs.builder()
                .bucket(bucketVideo).object(chunkPath).build());
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    /** 上传单个分片 */
    public void uploadChunk(String fileMd5, int chunk, String localPath) {
        String chunkPath = getChunkPath(fileMd5) + chunk;
        try {
            minioClient.uploadObject(UploadObjectArgs.builder()
                .bucket(bucketVideo)
                .object(chunkPath)
                .filename(localPath)
                .build());
        } catch (Exception e) {
            throw new BusinessException("分片上传失败");
        }
    }

    /** 合并分片 + MD5 校验 */
    public String mergeChunks(String fileMd5, String fileName, int chunkTotal) {
        String chunkPath = getChunkPath(fileMd5);
        String extension = fileName.substring(fileName.lastIndexOf("."));
        String objectName = getObjectPath(fileMd5, extension);

        // 构建分片源列表
        List<ComposeSource> sources = new ArrayList<>();
        for (int i = 0; i < chunkTotal; i++) {
            sources.add(ComposeSource.builder()
                .bucket(bucketVideo)
                .object(chunkPath + i)
                .build());
        }

        // MinIO composeObject 合并
        try {
            minioClient.composeObject(ComposeObjectArgs.builder()
                .bucket(bucketVideo)
                .object(objectName)
                .sources(sources)
                .build());
        } catch (Exception e) {
            log.error("合并文件失败", e);
            throw new BusinessException("文件合并失败");
        }

        // ★ MD5 校验：下载合并后的文件，计算 MD5 与原始值比较
        validateMd5(fileMd5, objectName);

        // 文件信息入库
        MediaFiles mediaFile = new MediaFiles();
        mediaFile.setFileId(fileMd5);
        mediaFile.setFilename(fileName);
        mediaFile.setFilePath(objectName);
        mediaFile.setBucket(bucketVideo);
        mediaFilesMapper.insert(mediaFile);

        // ★ 创建转码任务（XXL-JOB 消费）
        MediaProcess task = new MediaProcess();
        task.setFileId(fileMd5);
        task.setFilename(fileName);
        task.setBucket(bucketVideo);
        task.setFilePath(objectName);
        task.setStatus("1");  // 待处理
        mediaProcessMapper.insert(task);

        // 清理分片文件
        clearChunks(chunkPath, chunkTotal);

        return "/" + bucketVideo + "/" + objectName;
    }

    /** MD5 校验 */
    private void validateMd5(String expectedMd5, String objectName) {
        try {
            File tempFile = File.createTempFile("md5check", ".tmp");
            minioClient.downloadObject(DownloadObjectArgs.builder()
                .bucket(bucketVideo)
                .object(objectName)
                .filename(tempFile.getAbsolutePath())
                .build());

            String actualMd5 = cn.hutool.crypto.digest.DigestUtil.md5Hex(tempFile);
            tempFile.delete();

            if (!expectedMd5.equals(actualMd5)) {
                // 校验失败，删除合并文件
                minioClient.removeObject(RemoveObjectArgs.builder()
                    .bucket(bucketVideo).object(objectName).build());
                throw new BusinessException("文件MD5校验失败，请重新上传");
            }
        } catch (BusinessException e) {
            throw e;
        } catch (Exception e) {
            throw new BusinessException("MD5校验异常");
        }
    }

    /** 清理分片文件 */
    private void clearChunks(String chunkPath, int total) {
        for (int i = 0; i < total; i++) {
            try {
                minioClient.removeObject(RemoveObjectArgs.builder()
                    .bucket(bucketVideo).object(chunkPath + i).build());
            } catch (Exception ignored) {}
        }
    }

    // ===== 工具方法 =====

    /** 分片存储目录：{md5前2位}/{md5}/chunk/ */
    private String getChunkPath(String fileMd5) {
        return fileMd5.substring(0, 1) + "/" +
               fileMd5.substring(1, 2) + "/" +
               fileMd5 + "/chunk/";
    }

    /** 合并后文件路径：{md5前2位}/{md5}/{md5}.{扩展名} */
    private String getObjectPath(String fileMd5, String ext) {
        return fileMd5.substring(0, 1) + "/" +
               fileMd5.substring(1, 2) + "/" +
               fileMd5 + "/" + fileMd5 + ext;
    }
}
```

**面试被问"断点续传怎么实现"时你怎么答**：

> "前端计算文件 MD5 后把文件切成 5MB 的分片。每传一个分片前先调 `/checkChunk` 接口确认这个分片是否已上传，已上传就跳过。上传中断后，下次重传时前端从第一个未上传的分片继续。所有分片传完后调 `/mergeChunks`，后端用 MinIO 的 composeObject 接口合并分片，合并后做 MD5 校验确保文件完整。"

**面试追问"MD5 秒传是什么意思"**：

> "用户上传文件前，前端先算文件的 MD5 发给后端。后端查 `media_files` 表，如果这个 MD5 已经有记录了，说明别人上传过同样的文件，直接返回已有文件的地址。用户不用传任何数据就完成了'上传'——既省了带宽，又省了存储空间。"

---

## 第3-4天：FFmpeg 转码 + XXL-JOB 调度 + 双重锁

### 2.1 XXL-JOB 环境

```bash
# 下载 XXL-JOB 源码
git clone https://github.com/xuxueli/xxl-job.git
cd xxl-job

# 导入 xxl-job-admin 模块到 IDEA
# 修改 application.properties 中的数据库连接
# 运行 xxl-job-admin 的 XxlJobAdminApplication

# 访问 http://localhost:8080/xxl-job-admin
# 默认账号 admin/123456
```

在 video-service 的 pom.xml 加依赖：

```xml
<dependency>
    <groupId>com.xuxueli</groupId>
    <artifactId>xxl-job-core</artifactId>
    <version>2.4.1</version>
</dependency>
```

配置：

```yaml
# application.yml
xxl:
  job:
    admin:
      addresses: http://localhost:8080/xxl-job-admin
    executor:
      appname: zsf-video-executor
      port: 9999
      logpath: ./logs/xxl-job
      logretentiondays: 7
```

```java
// com.zsf.video.config.XxlJobConfig.java
@Configuration
public class XxlJobConfig {
    @Value("${xxl.job.admin.addresses}")
    private String adminAddresses;
    @Value("${xxl.job.executor.appname}")
    private String appname;
    @Value("${xxl.job.executor.port}")
    private int port;

    @Bean
    public XxlJobSpringExecutor xxlJobExecutor() {
        XxlJobSpringExecutor executor = new XxlJobSpringExecutor();
        executor.setAdminAddresses(adminAddresses);
        executor.setAppname(appname);
        executor.setPort(port);
        return executor;
    }
}
```

### 2.2 视频转码任务 + 双重锁

```java
// com.zsf.video.task.VideoProcessTask.java
@Component
@Slf4j
@RequiredArgsConstructor
public class VideoProcessTask {

    private final MediaProcessMapper mediaProcessMapper;
    private final MediaFileService mediaFileService;
    private final MediaFilesMapper mediaFilesMapper;
    private final RedissonClient redissonClient;

    @Value("${videoprocess.ffmpegpath}")
    private String ffmpegPath;

    /**
     * ★ XXL-JOB 分片广播任务
     * 
     * 面试考点：分片广播 + 双重锁
     * 
     * 为什么分片广播？
     *   多个执行器实例启动时，XXL-JOB 把任务广播给所有实例。
     *   每个实例通过 shardIndex/shardTotal 只处理属于自己的那部分数据，
     *   避免多个实例重复处理同一批任务。
     * 
     * 为什么双重锁？
     *   第一重：数据库乐观锁（version 字段），处理正常情况
     *   第二重：Redis 分布式锁，处理网络分区等极端情况
     */
    @XxlJob("videoProcessJob")
    public void processVideos() {
        int shardIndex = XxlJobHelper.getShardIndex();  // 当前分片序号
        int shardTotal = XxlJobHelper.getShardTotal();  // 分片总数

        log.info("视频转码任务开始: shardIndex={}, shardTotal={}", shardIndex, shardTotal);

        // 每次取的条数 = CPU 核心数（不让转码撑爆服务器）
        int batchSize = Runtime.getRuntime().availableProcessors();
        List<MediaProcess> tasks = mediaProcessMapper.selectPendingTasks(
            shardIndex, shardTotal, batchSize
        );

        if (tasks.isEmpty()) {
            log.info("无待处理转码任务");
            return;
        }

        CountDownLatch latch = new CountDownLatch(tasks.size());

        for (MediaProcess task : tasks) {
            new Thread(() -> {
                try {
                    processOneVideo(task);
                } catch (Exception e) {
                    log.error("转码失败: taskId={}", task.getId(), e);
                } finally {
                    latch.countDown();
                }
            }).start();
        }

        try {
            latch.await(30, TimeUnit.MINUTES);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        log.info("视频转码任务结束");
    }

    /**
     * ★ 处理单个视频 —— 双重锁
     */
    private void processOneVideo(MediaProcess task) {
        Long taskId = task.getId();
        String lockKey = "lock:transcode:" + taskId;

        // ===== 第一重锁：数据库乐观锁（version 字段） =====
        // UPDATE media_process SET status='2', version=version+1 
        // WHERE id=? AND status='1' AND version=?
        int affected = mediaProcessMapper.startTask(taskId, task.getVersion());
        if (affected == 0) {
            log.info("任务已被其他实例抢占（乐观锁）: {}", taskId);
            return;  // 抢占失败，说明别的实例已经在处理了
        }

        // ===== 第二重锁：Redis 分布式锁（防止网络分区时乐观锁失效） =====
        RLock lock = redissonClient.getLock(lockKey);
        try {
            if (!lock.tryLock(5, 30, TimeUnit.SECONDS)) {
                // Redis 锁没抢到，回滚乐观锁
                mediaProcessMapper.rollbackTask(taskId);
                log.info("任务已被其他实例抢占（Redis锁）: {}", taskId);
                return;
            }

            // ===== 真正开始转码 =====
            log.info("开始转码: fileId={}, file={}", task.getFileId(), task.getFilename());

            // 1. 从 MinIO 下载源文件
            File sourceFile = mediaFileService.downloadFromMinIO(
                task.getBucket(), task.getFilePath()
            );
            if (sourceFile == null) {
                failTask(taskId, "下载源文件失败");
                return;
            }

            // 2. FFmpeg 转码（核心步骤）
            File mp4File = File.createTempFile("transcode", ".mp4");
            String result = transcode(sourceFile, mp4File);

            // 3. 上传转码后的文件到 MinIO
            if ("success".equals(result)) {
                String mp4Path = getMp4Path(task.getFileId());
                mediaFileService.uploadToMinIO(mp4File, "video/mp4",
                    task.getBucket(), mp4Path);
                String url = "/" + task.getBucket() + "/" + mp4Path;

                // 更新任务状态为成功
                mediaProcessMapper.finishTask(taskId, url);
                log.info("转码成功: {} -> {}", task.getFileId(), url);
            } else {
                failTask(taskId, result);
            }

            // 清理临时文件
            sourceFile.delete();
            mp4File.delete();

        } catch (Exception e) {
            log.error("转码异常: taskId={}", taskId, e);
            failTask(taskId, e.getMessage());
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    /**
     * ★ FFmpeg 转码命令
     */
    private String transcode(File source, File target) {
        List<String> command = new ArrayList<>();
        command.add(ffmpegPath);
        command.add("-i");
        command.add(source.getAbsolutePath());
        command.add("-c:v");
        command.add("libx264");     // H.264 编码
        command.add("-crf");
        command.add("23");          // 画质（0-51，越小画质越好，23是平衡点）
        command.add("-preset");
        command.add("fast");        // 编码速度
        command.add("-y");          // 覆盖输出文件
        command.add(target.getAbsolutePath());

        try {
            ProcessBuilder builder = new ProcessBuilder(command);
            builder.redirectErrorStream(true);
            Process process = builder.start();

            // 读取 FFmpeg 输出（防止 buffer 满了阻塞）
            StringBuilder output = new StringBuilder();
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(process.getInputStream()))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    output.append(line).append("\n");
                }
            }

            int exitCode = process.waitFor();
            return exitCode == 0 ? "success" : output.toString();
        } catch (Exception e) {
            return "FFmpeg执行异常: " + e.getMessage();
        }
    }

    private void failTask(Long taskId, String errorMsg) {
        mediaProcessMapper.failTask(taskId, errorMsg);
        log.error("转码失败: taskId={}, error={}", taskId, errorMsg);
    }

    private String getMp4Path(String fileMd5) {
        return fileMd5.substring(0, 1) + "/" +
               fileMd5.substring(1, 2) + "/" +
               fileMd5 + "/" + fileMd5 + ".mp4";
    }
}
```

### 2.3 分片查询 SQL（MediaProcessMapper.xml）

```xml
<!-- 分片查询待处理任务 -->
<select id="selectPendingTasks" resultType="com.zsf.video.entity.MediaProcess">
    SELECT * FROM media_process
    WHERE status = '1'
      AND id % #{shardTotal} = #{shardIndex}
    ORDER BY create_time ASC
    LIMIT #{limit}
</select>

<!-- ★ 乐观锁抢占任务 -->
<update id="startTask">
    UPDATE media_process
    SET status = '2', version = version + 1
    WHERE id = #{id} AND version = #{version}
</update>

<!-- 抢占失败回滚 -->
<update id="rollbackTask">
    UPDATE media_process SET status = '1' WHERE id = #{id}
</update>

<!-- 任务完成 -->
<update id="finishTask">
    UPDATE media_process
    SET status = '2', url = #{url}, finish_time = NOW()
    WHERE id = #{id}
</update>
```

### 2.4 XXL-JOB 调度中心配置

1. 登录 http://localhost:8080/xxl-job-admin
2. 执行器管理 → 新增 → appname=`zsf-video-executor`，自动注册
3. 任务管理 → 新增：
   - 路由策略：**分片广播**
   - 调度类型：CRON `0 */5 * * * ?`（每5分钟一次）
   - JobHandler：`videoProcessJob`

---

## 复杂业务补充 A：多清晰度转码（0.5天）

> **简历价值**：不是转一个 MP4 就完了。360p/720p/1080p 多清晰度输出，前端根据网络自适应切换，这才是 B站级别的视频处理。

### 在 VideoProcessTask 的 `processOneVideo` 中，转码成功后追加：

```java
/**
 * ★ 生成多清晰度版本
 *
 * 面试怎么说："只转一个分辨率不够。我输出三种清晰度——
 * 360p 给弱网/移动端，720p 是默认，1080p 给大屏/WiFi。
 * 前端用 HLS 的 EXT-X-STREAM-INF 标签做自适应切换。"
 */
private void generateMultiQuality(File sourceFile, String fileMd5, String bucket, String userId) {
    // 360p（流畅）：小屏/弱网
    transcodeToQuality(sourceFile, fileMd5, bucket, "360p",
        "640x360", "500k", userId);
    // 720p（高清）：标准
    transcodeToQuality(sourceFile, fileMd5, bucket, "720p",
        "1280x720", "1500k", userId);
    // 1080p（超清）：大屏/WiFi
    transcodeToQuality(sourceFile, fileMd5, bucket, "1080p",
        "1920x1080", "3000k", userId);
}

private void transcodeToQuality(File source, String md5, String bucket,
                                 String quality, String resolution, String bitrate,
                                 String userId) {
    String qualityPath = md5.substring(0, 1) + "/" + md5.substring(1, 2) +
        "/" + md5 + "/" + md5 + "_" + quality + ".mp4";
    File target = File.createTempFile("transcode_" + quality, ".mp4");

    List<String> cmd = List.of(
        ffmpegPath, "-i", source.getAbsolutePath(),
        "-c:v", "libx264", "-s", resolution, "-b:v", bitrate,
        "-c:a", "aac", "-b:a", "64k",
        "-preset", "fast", "-y", target.getAbsolutePath()
    );

    try {
        int exitCode = new ProcessBuilder(cmd)
            .redirectErrorStream(true)
            .start()
            .waitFor();

        if (exitCode == 0) {
            mediaFileService.uploadToMinIO(target, "video/mp4", bucket, qualityPath);
            // 记录文件信息到 video_file 表，file_type=quality
            saveQualityFileInfo(md5, quality, qualityPath, target.length());
        }

        // 转码进度：每完成一个清晰度就推送一次
        notifyProgress(userId, md5, quality.equals("360p") ? 33 : quality.equals("720p") ? 66 : 100);
    } finally {
        target.delete();
    }
}
```

---

## 复杂业务补充 B：转码进度实时推送（0.5天）

> **简历价值**：UP主上传视频后看到"转码中...33% → 66% → 完成"
>
> **架构说明**：video-service 通过 `Redisson RTopic` 发布进度通知，chat-service 的 `NotificationBridge`（见 Phase 3）订阅后通过 Netty 推给用户。跨服务通信不走 STOMP WebSocket。

```java
// 在 VideoProcessTask 中追加

private static final String NOTIFY_TOPIC = "notification:topic";

/**
 * ★ 实时推送转码进度给上传者（通过 Redisson RTopic，chat-service 订阅后投递）
 *
 * 面试怎么说："转码不是一瞬间的事。UP主上传完看到'处理中'就走了，
 * 不知道什么时候能发布。我加了进度推送——每完成一个清晰度就推一
 * 次，完成 360p 推 33%，720p 推 66%，1080p 推 100%。
 * video-service 通过 Redisson RTopic 发布进度通知，
 * chat-service 的 NotificationBridge 订阅后通过 Netty 推给 UP 主。
 * 跨服务通信不走 HTTP 轮询，实时性有保障。"
 */
private void notifyProgress(String userId, String fileId, int percent) {
    NotificationDto notification = new NotificationDto();
    notification.setType("TRANSCODE_PROGRESS");
    notification.setTarget("user:" + userId);
    notification.setData(Map.of(
        "fileId", fileId,
        "percent", percent,
        "stage", percent < 50 ? "转码中" : percent < 100 ? "上传中" : "完成"
    ));

    redissonClient.getTopic(NOTIFY_TOPIC).publish(notification);
}

// ★ 也可以在转码线程中通过 FFmpeg 的 duration 计算真实百分比：
private void notifyProgressByTime(String userId, String fileId, int totalSeconds, int currentSecond) {
    int percent = (int) (currentSecond * 100.0 / totalSeconds);

    NotificationDto notification = new NotificationDto();
    notification.setType("TRANSCODE_PROGRESS");
    notification.setTarget("user:" + userId);
    notification.setData(Map.of(
        "fileId", fileId,
        "percent", Math.min(percent, 99),  // 留 1% 给上传步骤
        "stage", "转码中"
    ));

    redissonClient.getTopic(NOTIFY_TOPIC).publish(notification);
}
```

> **依赖注入**（VideoProcessTask 中已有 `RedissonClient redissonClient`，无需额外添加。`NotificationDto` 从 zsf-common 引入）

---

## Phase 4 完成 Checklist

- [ ] MinIO 分片上传跑通（前端上传 → 后端合并 → MD5 校验）
- [ ] 秒传：相同 MD5 文件直接返回已有 URL
- [ ] MinIO 分片清理正常（合并后删除分片，异常时也清理）
- [ ] XXL-JOB 调度中心能发现执行器
- [ ] 分片广播任务正常执行（只处理属于自己的那部分数据）
- [ ] 乐观锁：两个执行器不会重复处理同一任务
- [ ] Redis 锁：极端情况下作为第二重保障
- [ ] FFmpeg 转码成功，输出 MP4 文件
- [ ] ★ 多清晰度转码（360p/720p/1080p）三路输出
- [ ] ★ 转码进度 RTopic 实时推送
- [ ] Git tag: `v4.0-video-enhanced`

---

## 面试重点：双重锁怎么讲

> "XXL-JOB 用了分片广播模式，多个执行器实例通过 `id % shardTotal = shardIndex` 分片，各拿各的数据，不会冲突。
>
> 但同一个分片内的任务可能被调度中心重复分发——比如网络抖动导致调度中心以为执行器挂了，又把任务发给另一个实例。所以我加了双重锁：
>
> 第一重是数据库乐观锁，`UPDATE ... WHERE version = ?`，先到先得；
> 第二重是 Redis 分布式锁，处理极端情况。比如调度中心和应用之间的网络分区，两个实例都读到了同一个 version 值，乐观锁可能同时成功，这时候 Redis 锁来做最终裁决。Redisson 的 `tryLock` 是原子操作，保证只有一个实例能拿到锁。"

---

## 前端配套

| 页面 | 路由 | 调用的接口 | 说明 |
|------|------|-----------|------|
| Upload（增强） | `/upload` | checkFile/checkChunk/uploadChunk/mergeChunks | 分片上传 + 断点续传 + 进度条 |
| VideoPlayer（增强） | `/video/:id` | 多清晰度 M3U8 | 清晰度切换 + 转码进度显示 |

**分片上传流程（`composables/useUpload.js`）**：

```
1. 用户选文件 → spark-md5 计算文件 MD5（显示"正在计算MD5..."）
2. POST /api/video/upload/checkFile?fileMd5=xxx
   → exist=true → 秒传完成，直接跳转
   → exist=false → 继续
3. 文件切成 5MB 分片，串行上传（可并行 3 片加速）：
   for chunk 0..N:
     POST /api/video/upload/checkChunk?fileMd5=xxx&chunk=i
       → exist=true → 跳过此片
       → exist=false → POST /api/video/upload/uploadChunk（multipart）
   UploadProgress.vue 显示：`已上传 15/30 片 (50%)`
4. 全部上传完成 → POST /api/video/upload/mergeChunks
   → 后端 MD5 校验 → 返回成功/失败
```

**前端状态机**：

```
计算MD5 → 秒传检测 → [秒传命中: 完成] / [未命中: 分片上传]
→ 检查每片 → 跳过已有 → 上传缺失片 → 合并 → MD5校验 → 完成
```

**清晰度切换（VideoPlayer.vue）**：
- 后端转码完成后推送进度通知（Redisson RTopic → Netty → WebSocket 推给前端）
- 前端收到 `TRANSCODE_PROGRESS` 通知后显示"转码中...66%"
- 转码完成后高清选项（360p / 720p / 1080p）变为可用
- hls.js 支持自适应码率，前端只需切换 M3U8 URL

**接口契约（新增/变更）**：

```
POST /api/video/upload/checkFile     ?fileMd5=xxx           → {exist: true/false}
POST /api/video/upload/checkChunk    ?fileMd5=xxx&chunk=i   → {exist: true/false}
POST /api/video/upload/uploadChunk   multipart(file, fileMd5, chunk) → void
POST /api/video/upload/mergeChunks   {fileMd5, fileName, chunkTotal} → {url: "..."}

WebSocket 通知（chat-service 通过 Netty 推送）：
  {type: "TRANSCODE_PROGRESS", fileId, percent: 66, stage: "转码中"}
```

> **注意**：转码进度通知走 WebSocket（`useWebSocket.js` 收到后判断 type 分发到 Pinia video store），不走 HTTP 轮询。

---

下一步：[Phase 5：搜索引擎（ES + IK 分词）](./众视坊-Phase5-搜索引擎.md)

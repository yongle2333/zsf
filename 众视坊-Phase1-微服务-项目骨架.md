# Phase 1：微服务版 —— 项目骨架 + 用户模块

> **工期**：3-4 天
> **目标**：搭建微服务项目结构，跑通 Nacos 注册发现 + Gateway 路由 + 用户注册登录 + JWT 鉴权

---

## 第1天：父工程 + 公共模块 + Nacos

### 1.1 创建父工程

```xml
<!-- zsf-cloud/pom.xml -->
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <groupId>com.zsf</groupId>
    <artifactId>zsf-cloud</artifactId>
    <version>1.0.0</version>
    <packaging>pom</packaging>
    <name>众视坊-微服务</name>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.0</version>
    </parent>

    <properties>
        <java.version>17</java.version>
        <spring-cloud.version>2023.0.0</spring-cloud.version>
        <spring-cloud-alibaba.version>2023.0.1.0</spring-cloud-alibaba.version>
        <mybatis-plus.version>3.5.5</mybatis-plus.version>
        <hutool.version>5.8.25</hutool.version>
        <jjwt.version>0.12.3</jjwt.version>
        <netty.version>4.1.104.Final</netty.version>
        <redisson.version>3.27.0</redisson.version>
        <es.version>8.15.0</es.version>
    </properties>

    <modules>
        <module>zsf-common</module>
        <module>zsf-gateway</module>
        <module>zsf-user-service</module>
        <module>zsf-video-service</module>
        <module>zsf-chat-service</module>
        <module>zsf-search-service</module>
        <module>zsf-ai-service</module>
    </modules>

    <dependencyManagement>
        <dependencies>
            <!-- Spring Cloud -->
            <dependency>
                <groupId>org.springframework.cloud</groupId>
                <artifactId>spring-cloud-dependencies</artifactId>
                <version>${spring-cloud.version}</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
            <!-- Spring Cloud Alibaba -->
            <dependency>
                <groupId>com.alibaba.cloud</groupId>
                <artifactId>spring-cloud-alibaba-dependencies</artifactId>
                <version>${spring-cloud-alibaba.version}</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
            <!-- 公共工具 -->
            <dependency>
                <groupId>cn.hutool</groupId>
                <artifactId>hutool-all</artifactId>
                <version>${hutool.version}</version>
            </dependency>
            <dependency>
                <groupId>com.baomidou</groupId>
                <artifactId>mybatis-plus-spring-boot3-starter</artifactId>
                <version>${mybatis-plus.version}</version>
            </dependency>
            <!-- JWT -->
            <dependency>
                <groupId>io.jsonwebtoken</groupId>
                <artifactId>jjwt-api</artifactId>
                <version>${jjwt.version}</version>
            </dependency>
            <dependency>
                <groupId>io.jsonwebtoken</groupId>
                <artifactId>jjwt-impl</artifactId>
                <version>${jjwt.version}</version>
                <scope>runtime</scope>
            </dependency>
            <dependency>
                <groupId>io.jsonwebtoken</groupId>
                <artifactId>jjwt-jackson</artifactId>
                <version>${jjwt.version}</version>
                <scope>runtime</scope>
            </dependency>
            <!-- Redisson -->
            <dependency>
                <groupId>org.redisson</groupId>
                <artifactId>redisson-spring-boot-starter</artifactId>
                <version>${redisson.version}</version>
            </dependency>
            <!-- Elasticsearch -->
            <dependency>
                <groupId>co.elastic.clients</groupId>
                <artifactId>elasticsearch-java</artifactId>
                <version>${es.version}</version>
            </dependency>
            <!-- MinIO -->
            <dependency>
                <groupId>io.minio</groupId>
                <artifactId>minio</artifactId>
                <version>8.5.7</version>
            </dependency>
            <!-- RabbitMQ -->
            <dependency>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-starter-amqp</artifactId>
            </dependency>
        </dependencies>
    </dependencyManagement>

    <!-- 所有模块通用的依赖 -->
    <dependencies>
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <optional>true</optional>
        </dependency>
        <dependency>
            <groupId>cn.hutool</groupId>
            <artifactId>hutool-all</artifactId>
        </dependency>
    </dependencies>
</project>
```

### 1.2 zsf-common 公共模块

```
zsf-common/
├── pom.xml
└── src/main/java/com/zsf/common/
    ├── dto/
    │   └── Result.java          # 统一响应体
    ├── exception/
    │   ├── BusinessException.java
    │   └── GlobalExceptionHandler.java
    ├── utils/
    │   ├── JwtUtil.java         # JWT 工具
    │   ├── SnowflakeUtil.java   # 雪花ID生成
    │   └── JsonUtil.java        # JSON工具
    └── constant/
        └── CommonConstant.java
```

**统一响应体**：

```java
package com.zsf.common.dto;

import lombok.Data;

@Data
public class Result<T> {
    private int code;
    private String message;
    private T data;

    public static <T> Result<T> ok(T data) {
        Result<T> r = new Result<>();
        r.code = 200;
        r.message = "success";
        r.data = data;
        return r;
    }

    public static <T> Result<T> ok() {
        return ok(null);
    }

    public static <T> Result<T> fail(int code, String message) {
        Result<T> r = new Result<>();
        r.code = code;
        r.message = message;
        return r;
    }

    public static <T> Result<T> fail(String message) {
        return fail(500, message);
    }
}
```

**雪花ID工具**：

```java
package com.zsf.common.utils;

import cn.hutool.core.lang.Snowflake;
import cn.hutool.core.util.IdUtil;

public class SnowflakeUtil {
    private static final Snowflake SNOWFLAKE = IdUtil.getSnowflake(1, 1);

    public static String nextIdStr() {
        return SNOWFLAKE.nextIdStr();
    }

    public static long nextId() {
        return SNOWFLAKE.nextId();
    }
}
```

**跨服务通知 DTO**（chat-service 和 video-service 共用）：

```java
// com.zsf.common.dto.NotificationDto.java
package com.zsf.common.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class NotificationDto {
    private String type;      // MODERATION_RESULT / TRANSCODE_PROGRESS / AUDIT_NOTIFY
    private String target;    // "user:" + userId  or "moderation_bucket:" + bucket
    private Map<String, Object> data;
}
```

**JWT 工具**：

```java
package com.zsf.common.utils;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;
import java.util.Date;

public class JwtUtil {

    // 生产环境放配置中心，这里先用常量
    private static final String SECRET = "zsf-cloud-jwt-secret-key-2026-must-be-32-bytes!!";
    private static final long EXPIRE_MS = 7 * 24 * 60 * 60 * 1000L; // 7天

    private static final SecretKey KEY = Keys.hmacShaKeyFor(SECRET.getBytes(StandardCharsets.UTF_8));

    public static String generateToken(String userId) {
        return Jwts.builder()
            .subject(userId)
            .issuedAt(new Date())
            .expiration(new Date(System.currentTimeMillis() + EXPIRE_MS))
            .signWith(KEY)
            .compact();
    }

    public static String getUserId(String token) {
        return parseClaims(token).getSubject();
    }

    public static boolean validate(String token) {
        try {
            parseClaims(token);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private static Claims parseClaims(String token) {
        return Jwts.parser()
            .verifyWith(KEY)
            .build()
            .parseSignedClaims(token)
            .getPayload();
    }
}
```

### 1.3 启动 Nacos

```bash
# Docker 启动（已包含在前面的 docker-compose 里）
docker-compose up -d nacos

# 验证
curl http://localhost:8848/nacos
# 浏览器访问 http://localhost:8848/nacos，默认用户名密码 nacos/nacos
```

---

## 第2天：Gateway + 用户服务

### 2.1 zsf-gateway（API 网关）

```
zsf-gateway/
├── pom.xml
└── src/main/resources/
    └── application.yml
```

```xml
<!-- zsf-gateway/pom.xml -->
<project>
    <parent>
        <groupId>com.zsf</groupId>
        <artifactId>zsf-cloud</artifactId>
        <version>1.0.0</version>
    </parent>
    <artifactId>zsf-gateway</artifactId>

    <dependencies>
        <dependency>
            <groupId>org.springframework.cloud</groupId>
            <artifactId>spring-cloud-starter-gateway</artifactId>
        </dependency>
        <dependency>
            <groupId>com.alibaba.cloud</groupId>
            <artifactId>spring-cloud-starter-alibaba-nacos-discovery</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.cloud</groupId>
            <artifactId>spring-cloud-starter-loadbalancer</artifactId>
        </dependency>
        <dependency>
            <groupId>com.zsf</groupId>
            <artifactId>zsf-common</artifactId>
            <version>1.0.0</version>
        </dependency>
    </dependencies>
</project>
```

```yaml
# zsf-gateway/src/main/resources/application.yml
server:
  port: 8080

spring:
  application:
    name: zsf-gateway
  cloud:
    nacos:
      discovery:
        server-addr: localhost:8848
    gateway:
      discovery:
        locator:
          enabled: true
          lower-case-service-id: true
      routes:
        # 用户服务
        - id: user-service
          uri: lb://zsf-user-service
          predicates:
            - Path=/api/user/**
          filters:
            - StripPrefix=0
        # 视频服务
        - id: video-service
          uri: lb://zsf-video-service
          predicates:
            - Path=/api/video/**
          filters:
            - StripPrefix=0
        # 聊天服务（HTTP部分）
        - id: chat-service
          uri: lb://zsf-chat-service
          predicates:
            - Path=/api/chat/**
          filters:
            - StripPrefix=0
        # 搜索服务
        - id: search-service
          uri: lb://zsf-search-service
          predicates:
            - Path=/api/search/**
          filters:
            - StripPrefix=0
        # AI 服务
        - id: ai-service
          uri: lb://zsf-ai-service
          predicates:
            - Path=/api/ai/**
          filters:
            - StripPrefix=0
      # 跨域配置
      globalcors:
        cors-configurations:
          '[/**]':
            allowedOrigins: "*"
            allowedMethods: "*"
            allowedHeaders: "*"
```

### 2.2 zsf-user-service（用户服务）

**pom.xml**：

```xml
<project>
    <parent>
        <groupId>com.zsf</groupId>
        <artifactId>zsf-cloud</artifactId>
        <version>1.0.0</version>
    </parent>
    <artifactId>zsf-user-service</artifactId>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>com.alibaba.cloud</groupId>
            <artifactId>spring-cloud-starter-alibaba-nacos-discovery</artifactId>
        </dependency>
        <dependency>
            <groupId>com.baomidou</groupId>
            <artifactId>mybatis-plus-spring-boot3-starter</artifactId>
        </dependency>
        <dependency>
            <groupId>com.mysql</groupId>
            <artifactId>mysql-connector-j</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-data-redis</artifactId>
        </dependency>
        <!-- 密码加密 -->
        <dependency>
            <groupId>org.springframework.security</groupId>
            <artifactId>spring-security-crypto</artifactId>
        </dependency>
        <dependency>
            <groupId>com.zsf</groupId>
            <artifactId>zsf-common</artifactId>
            <version>1.0.0</version>
        </dependency>
    </dependencies>
</project>
```

**application.yml**：

```yaml
server:
  port: 8081

spring:
  application:
    name: zsf-user-service
  datasource:
    url: jdbc:mysql://localhost:3306/user_db?useSSL=false&serverTimezone=Asia/Shanghai&characterEncoding=utf8mb4
    username: root
    password: root123
    driver-class-name: com.mysql.cj.jdbc.Driver
  data:
    redis:
      host: localhost
      port: 6379
  cloud:
    nacos:
      discovery:
        server-addr: localhost:8848

mybatis-plus:
  configuration:
    map-underscore-to-camel-case: true
    log-impl: org.apache.ibatis.logging.stdout.StdOutImpl
  global-config:
    db-config:
      id-type: assign_id
```

**实体类**：

```java
package com.zsf.user.entity;

import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import java.time.LocalDateTime;

@Data
@TableName("user_info")
public class UserInfo {
    @TableId
    private String userId;
    private String email;
    private String nickName;
    private String passwordHash;
    private String avatar;
    private Integer gender;
    private String signature;
    private Integer coinCount;
    private Integer status;
    private LocalDateTime lastLoginTime;
    private Long lastOffTime;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
}
```

**Mapper**：

```java
package com.zsf.user.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.zsf.user.entity.UserInfo;
import org.apache.ibatis.annotations.Mapper;

@Mapper
public interface UserInfoMapper extends BaseMapper<UserInfo> {
}
```

**注册登录 DTO**：

```java
package com.zsf.user.dto;

import lombok.Data;
import jakarta.validation.constraints.NotBlank;

@Data
public class RegisterDTO {
    @NotBlank String email;
    @NotBlank String nickName;
    @NotBlank String password;
}

@Data
public class LoginDTO {
    @NotBlank String email;
    @NotBlank String password;
}
```

**Service**：

```java
package com.zsf.user.service;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.zsf.common.exception.BusinessException;
import com.zsf.common.utils.JwtUtil;
import com.zsf.common.utils.SnowflakeUtil;
import com.zsf.user.dto.LoginDTO;
import com.zsf.user.dto.RegisterDTO;
import com.zsf.user.entity.UserInfo;
import com.zsf.user.mapper.UserInfoMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;

@Service
@RequiredArgsConstructor
public class UserService {

    private final UserInfoMapper userInfoMapper;
    private final BCryptPasswordEncoder passwordEncoder = new BCryptPasswordEncoder();

    public Map<String, String> register(RegisterDTO dto) {
        // 检查邮箱是否已注册
        Long count = userInfoMapper.selectCount(
            new LambdaQueryWrapper<UserInfo>().eq(UserInfo::getEmail, dto.getEmail())
        );
        if (count > 0) {
            throw new BusinessException("该邮箱已注册");
        }

        UserInfo user = new UserInfo();
        user.setUserId(SnowflakeUtil.nextIdStr());
        user.setEmail(dto.getEmail());
        user.setNickName(dto.getNickName());
        user.setPasswordHash(passwordEncoder.encode(dto.getPassword()));
        user.setStatus(1);
        userInfoMapper.insert(user);

        String token = JwtUtil.generateToken(user.getUserId());
        return Map.of("token", token, "userId", user.getUserId(), "nickName", user.getNickName());
    }

    public Map<String, String> login(LoginDTO dto) {
        UserInfo user = userInfoMapper.selectOne(
            new LambdaQueryWrapper<UserInfo>().eq(UserInfo::getEmail, dto.getEmail())
        );
        if (user == null) {
            throw new BusinessException("邮箱或密码错误");
        }
        if (!passwordEncoder.matches(dto.getPassword(), user.getPasswordHash())) {
            throw new BusinessException("邮箱或密码错误");
        }
        if (user.getStatus() == 0) {
            throw new BusinessException("账号已被禁用");
        }

        String token = JwtUtil.generateToken(user.getUserId());
        return Map.of("token", token, "userId", user.getUserId(), "nickName", user.getNickName());
    }
}
```

**Controller**：

```java
package com.zsf.user.controller;

import com.zsf.common.dto.Result;
import com.zsf.user.dto.LoginDTO;
import com.zsf.user.dto.RegisterDTO;
import com.zsf.user.service.UserService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/user")
@RequiredArgsConstructor
public class UserController {

    private final UserService userService;

    @PostMapping("/register")
    public Result<?> register(@Valid @RequestBody RegisterDTO dto) {
        return Result.ok(userService.register(dto));
    }

    @PostMapping("/login")
    public Result<?> login(@Valid @RequestBody LoginDTO dto) {
        return Result.ok(userService.login(dto));
    }
}
```

**启动类**：

```java
package com.zsf.user;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class UserServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(UserServiceApplication.class, args);
    }
}
```

---

## 第3天：JWT 鉴权 + Gateway 全局过滤器

### 3.1 Gateway JWT 过滤器

```java
// zsf-gateway/src/main/java/com/zsf/gateway/filter/AuthFilter.java
package com.zsf.gateway.filter;

import com.zsf.common.utils.JwtUtil;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.List;

@Component
public class AuthFilter implements GlobalFilter, Ordered {

    // 不需要鉴权的路径
    private static final List<String> WHITE_LIST = List.of(
        "/api/user/register",
        "/api/user/login"
    );

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        String path = exchange.getRequest().getURI().getPath();

        // 白名单直接放行
        if (WHITE_LIST.stream().anyMatch(path::startsWith)) {
            return chain.filter(exchange);
        }

        // WebSocket 升级请求放行（聊天服务自己处理鉴权）
        if ("websocket".equalsIgnoreCase(exchange.getRequest().getHeaders().getUpgrade())) {
            return chain.filter(exchange);
        }

        // 获取 Token
        String authHeader = exchange.getRequest().getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
        if (authHeader == null || !authHeader.startsWith("Bearer ")) {
            exchange.getResponse().setStatusCode(HttpStatus.UNAUTHORIZED);
            return exchange.getResponse().setComplete();
        }

        String token = authHeader.substring(7);
        if (!JwtUtil.validate(token)) {
            exchange.getResponse().setStatusCode(HttpStatus.UNAUTHORIZED);
            return exchange.getResponse().setComplete();
        }

        // 把 userId 传给下游服务
        String userId = JwtUtil.getUserId(token);
        ServerHttpRequest request = exchange.getRequest().mutate()
            .header("X-User-Id", userId)
            .build();

        return chain.filter(exchange.mutate().request(request).build());
    }

    @Override
    public int getOrder() {
        return -100;
    }
}
```

### 3.2 Gateway 启动类

```java
package com.zsf.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class GatewayApplication {
    public static void main(String[] args) {
        SpringApplication.run(GatewayApplication.class, args);
    }
}
```

---

## 第4天：联调验证

### 4.1 启动顺序

```bash
# 1. 先确保所有中间件已启动
docker-compose up -d

# 2. 手动建库（只第一次）
# 执行 众视坊-数据库设计.md 里的 user_db 建表 SQL

# 3. 启动服务（按顺序）
# Terminal 1: Nacos 已在 Docker 中
# Terminal 2: Gateway
cd zsf-gateway && mvn spring-boot:run

# Terminal 3: User Service
cd zsf-user-service && mvn spring-boot:run
```

### 4.2 验证清单

```bash
# 1. Nacos 是否正常
curl http://localhost:8848/nacos
# 登录 nacos/nacos → 服务管理 → 服务列表
# 应该看到 zsf-gateway 和 zsf-user-service 已注册

# 2. 注册
curl -X POST http://localhost:8080/api/user/register \
  -H "Content-Type: application/json" \
  -d '{"email":"test@zsf.com","nickName":"测试用户","password":"123456"}'

# 预期返回：
# {"code":200,"data":{"token":"eyJ...","userId":"...","nickName":"测试用户"}}

# 3. 登录
curl -X POST http://localhost:8080/api/user/login \
  -H "Content-Type: application/json" \
  -d '{"email":"test@zsf.com","password":"123456"}'

# 4. 测试 JWT 鉴权（不带 Token 访问需要鉴权的接口）
curl http://localhost:8080/api/user/profile
# 预期：401 Unauthorized

# 5. 带 Token 访问（先把上面登录拿到的 token 填进来）
curl http://localhost:8080/api/user/profile \
  -H "Authorization: Bearer eyJ..."
# 预期：正常返回（后面加了 profile 接口才有数据）
```

### 4.3 第4天收尾：加上获取个人信息接口

```java
// UserController 里追加
@GetMapping("/profile")
public Result<?> profile(@RequestHeader("X-User-Id") String userId) {
    UserInfo user = userService.getById(userId);
    if (user == null) {
        return Result.fail(404, "用户不存在");
    }
    // 脱敏：不返 passwordHash
    user.setPasswordHash(null);
    return Result.ok(user);
}
```

### 4.4 关注 / 取关 UP 主

> **对应的数据库表**：`user_follow`（已在数据库设计中建好）

**FollowDTO**：

```java
package com.zsf.user.dto;

import lombok.Data;

@Data
public class FollowDTO {
    private String followUserId;  // 被关注的用户ID
}
```

**FollowService**：

```java
package com.zsf.user.service;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.zsf.common.exception.BusinessException;
import com.zsf.user.entity.UserFollow;
import com.zsf.user.mapper.UserFollowMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
@RequiredArgsConstructor
public class FollowService {

    private final UserFollowMapper userFollowMapper;

    /**
     * 关注用户
     */
    @Transactional(rollbackFor = Exception.class)
    public void follow(String userId, String followUserId) {
        if (userId.equals(followUserId)) {
            throw new BusinessException("不能关注自己");
        }

        // 检查是否已关注
        Long count = userFollowMapper.selectCount(
            new LambdaQueryWrapper<UserFollow>()
                .eq(UserFollow::getUserId, userId)
                .eq(UserFollow::getFollowUserId, followUserId)
        );
        if (count > 0) {
            throw new BusinessException("已关注该用户");
        }

        UserFollow follow = new UserFollow();
        follow.setUserId(userId);
        follow.setFollowUserId(followUserId);
        follow.setStatus(1);
        userFollowMapper.insert(follow);
    }

    /**
     * 取消关注
     */
    @Transactional(rollbackFor = Exception.class)
    public void unfollow(String userId, String followUserId) {
        UserFollow follow = userFollowMapper.selectOne(
            new LambdaQueryWrapper<UserFollow>()
                .eq(UserFollow::getUserId, userId)
                .eq(UserFollow::getFollowUserId, followUserId)
        );
        if (follow == null) {
            throw new BusinessException("未关注该用户");
        }
        follow.setStatus(0);
        userFollowMapper.updateById(follow);
    }

    /**
     * 获取关注列表
     */
    public List<String> getFollowingList(String userId) {
        return userFollowMapper.selectList(
            new LambdaQueryWrapper<UserFollow>()
                .eq(UserFollow::getUserId, userId)
                .eq(UserFollow::getStatus, 1)
        ).stream().map(UserFollow::getFollowUserId).toList();
    }

    /**
     * 获取粉丝列表
     */
    public List<String> getFollowerList(String userId) {
        return userFollowMapper.selectList(
            new LambdaQueryWrapper<UserFollow>()
                .eq(UserFollow::getFollowUserId, userId)
                .eq(UserFollow::getStatus, 1)
        ).stream().map(UserFollow::getUserId).toList();
    }
}
```

**UserFollowMapper**：

```java
package com.zsf.user.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.zsf.user.entity.UserFollow;
import org.apache.ibatis.annotations.Mapper;

@Mapper
public interface UserFollowMapper extends BaseMapper<UserFollow> {
}
```

**UserFollow 实体**：

```java
package com.zsf.user.entity;

import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import java.time.LocalDateTime;

@Data
@TableName("user_follow")
public class UserFollow {
    @TableId
    private Long id;
    private String userId;
    private String followUserId;
    private Integer status;
    private LocalDateTime createTime;
}
```

**Controller**（追加到 UserController）：

```java
// ===== 关注相关接口 =====

@PostMapping("/follow")
public Result<?> follow(@RequestHeader("X-User-Id") String userId,
                        @Valid @RequestBody FollowDTO dto) {
    followService.follow(userId, dto.getFollowUserId());
    return Result.ok();
}

@PostMapping("/unfollow")
public Result<?> unfollow(@RequestHeader("X-User-Id") String userId,
                          @Valid @RequestBody FollowDTO dto) {
    followService.unfollow(userId, dto.getFollowUserId());
    return Result.ok();
}

@GetMapping("/following")
public Result<?> following(@RequestHeader("X-User-Id") String userId) {
    return Result.ok(followService.getFollowingList(userId));
}

@GetMapping("/followers")
public Result<?> followers(@RequestHeader("X-User-Id") String userId) {
    return Result.ok(followService.getFollowerList(userId));
}
```

> **面试怎么说**："关注功能是视频平台的核心社交纽带。关注关系存在 user_follow 表里，用复合唯一索引防止重复关注。后续的视频推荐会基于关注关系做协同过滤——'你关注的人也在看'是推荐系统的重要信号。"

---

## Phase 1 完成 Checklist

- [ ] 父工程 pom.xml 无误，`mvn clean install` 通过
- [ ] Nacos 注册中心启动，服务列表能看到 gateway 和 user-service
- [ ] 通过 Gateway 注册用户成功
- [ ] 通过 Gateway 登录拿到 Token
- [ ] 不带 Token 访问受保护接口 → 返回 401
- [ ] 带 Token 访问 → 正常返回
- [ ] 关注/取关接口正常，重复关注返回错误
- [ ] 关注列表和粉丝列表返回正确
- [ ] Git tag: `v1.0-user-module`

---

## 常见踩坑

### 坑1：Gateway 找不到 Nacos 服务
```
解决：检查 nacos 地址是否正确，Gateway 和业务服务都要配置
spring.cloud.nacos.discovery.server-addr
```

### 坑2：Gateway 全局过滤器取不到 Body
```
原因：Gateway 是响应式编程（WebFlux），不能直接读 Body
解决：鉴权用 Header 传 Token，不用 Body
```

### 坑3：Common 模块改了代码不生效
```
原因：子模块没有重新 install common
解决：先在根目录 mvn clean install -pl zsf-common，再启动服务
```

---

## 前端配套

| 页面 | 路由 | 调用的接口 | 说明 |
|------|------|-----------|------|
| Login | `/login` | `POST /api/user/login` | 登录成功存 token 到 localStorage |
| Register | `/register` | `POST /api/user/register` | 注册成功自动跳登录 |
| AppHeader | 全局组件 | `GET /api/user/profile` | 顶部导航栏，显示头像昵称或登录按钮 |
| UserProfile | `/user/:id` | `GET /api/user/profile`、`following`、`followers` | 用户主页 + 关注/粉丝列表 |
| FollowButton | 复用组件 | `POST /api/user/follow`、`/unfollow` | 关注/已关注状态切换 |

**技术要点**：
- Axios 拦截器自动注入 `Authorization: Bearer <token>`
- 401 响应统一处理：清除 token → 跳 `/login`
- Pinia `user.js` 管理登录态和用户信息，AppHeader 从 store 取

**接口契约**（前端只需知道这些）：

```
POST /api/user/register   Body: {email, nickName, password}     → {token, userId, nickName}
POST /api/user/login      Body: {email, password}               → {token, userId, nickName}
GET  /api/user/profile    Header: X-User-Id                      → UserInfo (不含 passwordHash)
POST /api/user/follow     Body: {followUserId}                   → void
POST /api/user/unfollow   Body: {followUserId}                   → void
GET  /api/user/following                                         → [userId, ...]
GET  /api/user/followers                                         → [userId, ...]
```

---

## 下一步

进入 [Phase 2：视频模块](./众视坊-Phase2-视频模块.md)

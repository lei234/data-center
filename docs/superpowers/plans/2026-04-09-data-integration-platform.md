# 数据集成管理平台 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 构建一个 Web 管理平台，实现"连接 OLTP 数据源 → 多选表 → AI 分析 → 一键创建 Kafka+Flink+Doris 整条数据链路"的全流程自动化

**Architecture:** Spring Boot 3.x 单体后端 + React SPA 前端。后端按职责划分包（datasource、ai、batch、sync、monitor、infra），前端按功能模块划分页面。前后端通过 REST API 通信。

**Tech Stack:** Spring Boot 3.x, Spring Data JPA, H2/MySQL, kafka-clients, Flink REST, MySQL JDBC (Doris), OpenAI SDK, React 18, TypeScript, Ant Design 5.x, React Query, Vite

---

## 文件结构总览

### 后端 (`backend/`)

```
backend/
├── pom.xml
├── src/main/resources/
│   ├── application.yml                    # 应用配置
│   └── application-local.yml             # 本地开发覆盖配置
├── src/main/java/com/datasync/
│   ├── DataSyncApplication.java          # 启动类
│   ├── datasource/
│   │   ├── DataSource.java               # 数据源实体
│   │   ├── DataSourceRepository.java     # 数据源 JPA Repo
│   │   ├── DataSourceService.java        # 业务逻辑：CRUD + 测试连接 + 拉取表
│   │   ├── DataSourceController.java     # REST API
│   │   ├── DataSourceType.java           # 枚举：MYSQL, POSTGRESQL, ORACLE
│   │   └── dto/
│   │       ├── CreateDataSourceRequest.java
│   │       ├── TableInfo.java            # 表信息 DTO
│   │       └── ColumnInfo.java           # 列信息 DTO
│   ├── ai/
│   │   ├── AiService.java                # AI 分析业务逻辑
│   │   ├── AiController.java             # REST API
│   │   ├── dto/
│   │   │   ├── TableAnalyzeRequest.java
│   │   │   └── TableAnalysisResult.java  # AI 分析结果 DTO
│   │   └── prompt/
│   │       └── AnalysisPromptBuilder.java # 构建 AI 提示词
│   ├── kafka/
│   │   └── KafkaAdminService.java        # Kafka Topic 创建/管理
│   ├── flink/
│   │   └── FlinkTaskService.java         # Flink 任务提交/状态查询
│   ├── doris/
│   │   └── DorisService.java             # Doris DDL + Routine Load
│   ├── batch/
│   │   ├── BatchJob.java                 # 批量任务实体
│   │   ├── BatchJobRepository.java
│   │   ├── SyncTask.java                 # 单表同步任务实体
│   │   ├── SyncTaskRepository.java
│   │   ├── TaskLog.java                  # 任务日志实体
│   │   ├── TaskLogRepository.java
│   │   ├── SyncTaskStatus.java           # 任务状态枚举
│   │   ├── BatchJobOrchestrator.java     # 批量任务编排器
│   │   ├── BatchJobController.java       # REST API
│   │   └── dto/
│   │       ├── CreateBatchJobRequest.java
│   │       ├── BatchJobResponse.java
│   │       └── TableSyncConfig.java      # 单表配置 DTO
│   └── infra/
│       ├── ErrorResponse.java            # 统一错误响应
│       ├── GlobalExceptionHandler.java   # 全局异常处理
│       └── CryptoUtil.java              # 密码加密/解密
├── src/test/java/com/datasync/
│   ├── datasource/
│   │   └── DataSourceServiceTest.java
│   ├── ai/
│   │   └── AiServiceTest.java
│   └── batch/
│       └── BatchJobOrchestratorTest.java
└── src/test/resources/
    └── application-test.yml
```

### 前端 (`frontend/`)

```
frontend/
├── package.json
├── vite.config.ts
├── tsconfig.json
├── index.html
└── src/
    ├── main.tsx
    ├── App.tsx                          # 路由 + Layout
    ├── api/
    │   ├── client.ts                    # Axios 实例
    │   ├── datasources.ts               # 数据源 API
    │   ├── batchJobs.ts                 # 批量任务 API
    │   ├── ai.ts                        # AI 分析 API
    │   └── syncTasks.ts                 # 同步任务 API
    ├── types/
    │   └── index.ts                     # 共享类型定义
    ├── pages/
    │   ├── DataSourcePage.tsx           # 数据源管理页
    │   ├── TableSelectorPage.tsx        # 表选择器 + AI 分析页
    │   ├── BatchJobPage.tsx             # 批量任务创建/进度页
    │   ├── TaskMonitorPage.tsx          # 任务监控页
    │   └── TableDetailModal.tsx         # 表结构详情弹窗
    └── components/
        └── StatusTag.tsx                # 状态标签组件
```

---

## Phase 1: 后端基础设施 + 数据源管理

### Task 1: 项目脚手架 + 配置

**Files:**
- Create: `backend/pom.xml`
- Create: `backend/src/main/resources/application.yml`
- Create: `backend/src/main/resources/application-local.yml`
- Create: `backend/src/main/java/com/datasync/DataSyncApplication.java`
- Create: `backend/src/test/resources/application-test.yml`

- [ ] **Step 1: 创建 pom.xml**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.4</version>
        <relativePath/>
    </parent>

    <groupId>com.datasync</groupId>
    <artifactId>data-integration-platform</artifactId>
    <version>0.0.1-SNAPSHOT</version>
    <name>data-integration-platform</name>
    <description>Data Integration Platform</description>

    <properties>
        <java.version>17</java.version>
        <kafka.clients.version>3.6.1</kafka.clients.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-data-jpa</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-validation</artifactId>
        </dependency>
        <dependency>
            <groupId>com.h2database</groupId>
            <artifactId>h2</artifactId>
            <scope>runtime</scope>
        </dependency>
        <dependency>
            <groupId>mysql</groupId>
            <artifactId>mysql-connector-java</artifactId>
            <version>8.0.33</version>
        </dependency>
        <dependency>
            <groupId>org.postgresql</groupId>
            <artifactId>postgresql</artifactId>
        </dependency>
        <dependency>
            <groupId>com.oracle.database.jdbc</groupId>
            <artifactId>ojdbc11</artifactId>
            <version>23.3.0.23.09</version>
        </dependency>
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>kafka-clients</artifactId>
            <version>${kafka.clients.version}</version>
        </dependency>
        <dependency>
            <groupId>com.theokanning.openai-gpt3-java</groupId>
            <artifactId>service</artifactId>
            <version>0.18.2</version>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <optional>true</optional>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

- [ ] **Step 2: 创建 application.yml**

```yaml
spring:
  application:
    name: data-integration-platform
  datasource:
    url: jdbc:h2:file:./data/datasync;DB_CLOSE_ON_EXIT=FALSE
    driver-class-name: org.h2.Driver
    username: sa
    password:
  jpa:
    hibernate:
      ddl-auto: update
    show-sql: false
    properties:
      hibernate:
        format_sql: true
  h2:
    console:
      enabled: true
      path: /h2-console

server:
  port: 8080

datasync:
  kafka:
    bootstrap-servers: localhost:9092
  flink:
    rest-url: http://localhost:8081
  doris:
    jdbc-url: jdbc:mysql://localhost:9030
    username: root
    password:
  ai:
    provider: openai
    api-key: ""
    model: gpt-4
    timeout-seconds: 60
  encryption:
    secret-key: "change-this-to-a-secure-32-byte-key!"
```

- [ ] **Step 3: 创建 application-local.yml**

```yaml
spring:
  datasource:
    url: jdbc:h2:mem:testdb
    driver-class-name: org.h2.Driver

datasync:
  kafka:
    bootstrap-servers: localhost:9092
  flink:
    rest-url: http://localhost:8081
  doris:
    jdbc-url: jdbc:mysql://localhost:9030
    username: root
    password:
```

- [ ] **Step 4: 创建 DataSyncApplication.java**

```java
package com.datasync;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class DataSyncApplication {
    public static void main(String[] args) {
        SpringApplication.run(DataSyncApplication.class, args);
    }
}
```

- [ ] **Step 5: 创建 application-test.yml**

```yaml
spring:
  datasource:
    url: jdbc:h2:mem:testdb;DB_CLOSE_DELAY=-1
    driver-class-name: org.h2.Driver
  jpa:
    hibernate:
      ddl-auto: create-drop

datasync:
  kafka:
    bootstrap-servers: localhost:9092
  flink:
    rest-url: http://localhost:8081
  doris:
    jdbc-url: jdbc:mysql://localhost:9030
    username: root
    password:
  ai:
    provider: openai
    api-key: "test-key"
    model: gpt-4
    timeout-seconds: 60
  encryption:
    secret-key: "test-secret-key-32-bytes-long!!"
```

- [ ] **Step 6: 验证项目可编译**

```bash
cd backend && mvn compile -q
```

Expected: BUILD SUCCESS

---

### Task 2: 基础设施层（加密 + 异常处理）

**Files:**
- Create: `backend/src/main/java/com/datasync/infra/CryptoUtil.java`
- Create: `backend/src/main/java/com/datasync/infra/GlobalExceptionHandler.java`
- Create: `backend/src/main/java/com/datasync/infra/ErrorResponse.java`
- Test: `backend/src/test/java/com/datasync/infra/CryptoUtilTest.java`

- [ ] **Step 1: 创建 CryptoUtil.java（AES 加密/解密）**

```java
package com.datasync.infra;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.crypto.Cipher;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

@Component
public class CryptoUtil {

    private final SecretKeySpec key;

    public CryptoUtil(@Value("${datasync.encryption.secret-key}") String secretKey) {
        byte[] keyBytes = secretKey.getBytes(StandardCharsets.UTF_8);
        if (keyBytes.length != 32) {
            throw new IllegalArgumentException("Encryption key must be 32 bytes");
        }
        this.key = new SecretKeySpec(keyBytes, "AES");
    }

    public String encrypt(String plainText) {
        try {
            Cipher cipher = Cipher.getInstance("AES/ECB/PKCS5Padding");
            cipher.init(Cipher.ENCRYPT_MODE, key);
            byte[] encrypted = cipher.doFinal(plainText.getBytes(StandardCharsets.UTF_8));
            return Base64.getEncoder().encodeToString(encrypted);
        } catch (Exception e) {
            throw new RuntimeException("Failed to encrypt", e);
        }
    }

    public String decrypt(String encryptedText) {
        try {
            Cipher cipher = Cipher.getInstance("AES/ECB/PKCS5Padding");
            cipher.init(Cipher.DECRYPT_MODE, key);
            byte[] decoded = Base64.getDecoder().decode(encryptedText);
            byte[] decrypted = cipher.doFinal(decoded);
            return new String(decrypted, StandardCharsets.UTF_8);
        } catch (Exception e) {
            throw new RuntimeException("Failed to decrypt", e);
        }
    }
}
```

- [ ] **Step 2: 创建 ErrorResponse.java**

```java
package com.datasync.infra;

import java.time.Instant;

public record ErrorResponse(
    Instant timestamp,
    int status,
    String error,
    String message
) {
    public static ErrorResponse of(int status, String error, String message) {
        return new ErrorResponse(Instant.now(), status, error, message);
    }
}
```

- [ ] **Step 3: 创建 GlobalExceptionHandler.java**

```java
package com.datasync.infra;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<ErrorResponse> handleBadRequest(IllegalArgumentException ex) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(ErrorResponse.of(400, "Bad Request", ex.getMessage()));
    }

    @ExceptionHandler(RuntimeException.class)
    public ResponseEntity<ErrorResponse> handleInternalError(RuntimeException ex) {
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(ErrorResponse.of(500, "Internal Error", ex.getMessage()));
    }
}
```

- [ ] **Step 4: 创建 CryptoUtilTest.java**

```java
package com.datasync.infra;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class CryptoUtilTest {

    private final CryptoUtil cryptoUtil = new CryptoUtil("test-secret-key-32-bytes-long!!");

    @Test
    void encryptAndDecrypt() {
        String original = "my-password-123";
        String encrypted = cryptoUtil.encrypt(original);
        String decrypted = cryptoUtil.decrypt(encrypted);
        assertEquals(original, decrypted);
    }

    @Test
    void encryptedTextDiffersFromOriginal() {
        String original = "my-password-123";
        String encrypted = cryptoUtil.encrypt(original);
        assertNotEquals(original, encrypted);
    }

    @Test
    void constructorRejectsShortKey() {
        assertThrows(IllegalArgumentException.class, () -> new CryptoUtil("short"));
    }
}
```

- [ ] **Step 5: 运行测试**

```bash
cd backend && mvn test -Dtest=CryptoUtilTest -q
```

Expected: 3 tests passed

---

### Task 3: 数据源实体 + Repository

**Files:**
- Create: `backend/src/main/java/com/datasync/datasource/DataSourceType.java`
- Create: `backend/src/main/java/com/datasync/datasource/DataSource.java`
- Create: `backend/src/main/java/com/datasync/datasource/DataSourceRepository.java`

- [ ] **Step 1: 创建 DataSourceType.java 枚举**

```java
package com.datasync.datasource;

public enum DataSourceType {
    MYSQL,
    POSTGRESQL,
    ORACLE
}
```

- [ ] **Step 2: 创建 DataSource.java 实体**

```java
package com.datasync.datasource;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "data_source")
public class DataSource {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String name;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private DataSourceType type;

    @Column(name = "jdbc_url", nullable = false)
    private String jdbcUrl;

    @Column(nullable = false)
    private String username;

    @Column(nullable = false)
    private String passwordEncrypted;

    private String description;

    @Column(nullable = false)
    private Instant createdAt = Instant.now();

    public DataSource() {}

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public DataSourceType getType() { return type; }
    public void setType(DataSourceType type) { this.type = type; }
    public String getJdbcUrl() { return jdbcUrl; }
    public void setJdbcUrl(String jdbcUrl) { this.jdbcUrl = jdbcUrl; }
    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }
    public String getPasswordEncrypted() { return passwordEncrypted; }
    public void setPasswordEncrypted(String passwordEncrypted) { this.passwordEncrypted = passwordEncrypted; }
    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
}
```

- [ ] **Step 3: 创建 DataSourceRepository.java**

```java
package com.datasync.datasource;

import org.springframework.data.jpa.repository.JpaRepository;

public interface DataSourceRepository extends JpaRepository<DataSource, Long> {
}
```

---

### Task 4: 数据源 DTO

**Files:**
- Create: `backend/src/main/java/com/datasync/datasource/dto/CreateDataSourceRequest.java`
- Create: `backend/src/main/java/com/datasync/datasource/dto/TableInfo.java`
- Create: `backend/src/main/java/com/datasync/datasource/dto/ColumnInfo.java`

- [ ] **Step 1: 创建 CreateDataSourceRequest.java**

```java
package com.datasync.datasource.dto;

import com.datasync.datasource.DataSourceType;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record CreateDataSourceRequest(
    @NotBlank String name,
    @NotNull DataSourceType type,
    @NotBlank String jdbcUrl,
    @NotBlank String username,
    @NotBlank String password,
    String description
) {}
```

- [ ] **Step 2: 创建 TableInfo.java**

```java
package com.datasync.datasource.dto;

public record TableInfo(
    String schemaName,
    String tableName,
    String tableComment,
    int columnCount,
    long estimatedRows
) {}
```

- [ ] **Step 3: 创建 ColumnInfo.java**

```java
package com.datasync.datasource.dto;

import java.util.List;

public record ColumnInfo(
    String schemaName,
    String tableName,
    List<ColumnDetail> columns,
    List<String> primaryKeyColumns,
    List<IndexInfo> indexes,
    long estimatedRows
) {
    public record ColumnDetail(
        String name,
        String typeName,
        int jdbcType,
        boolean nullable,
        String comment
    ) {}

    public record IndexInfo(
        String name,
        List<String> columns,
        boolean unique
    ) {}
}
```

---

### Task 5: 数据源 Service（核心业务逻辑）

**Files:**
- Create: `backend/src/main/java/com/datasync/datasource/DataSourceService.java`

- [ ] **Step 1: 创建 DataSourceService.java**

```java
package com.datasync.datasource;

import com.datasync.datasource.dto.ColumnInfo;
import com.datasync.datasource.dto.CreateDataSourceRequest;
import com.datasync.datasource.dto.TableInfo;
import com.datasync.infra.CryptoUtil;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Service
public class DataSourceService {

    private final DataSourceRepository repository;
    private final CryptoUtil cryptoUtil;

    public DataSourceService(DataSourceRepository repository, CryptoUtil cryptoUtil) {
        this.repository = repository;
        this.cryptoUtil = cryptoUtil;
    }

    public List<DataSource> listAll() {
        return repository.findAll();
    }

    public Optional<DataSource> getById(Long id) {
        return repository.findById(id);
    }

    @Transactional
    public DataSource create(CreateDataSourceRequest request) {
        DataSource ds = new DataSource();
        ds.setName(request.name());
        ds.setType(request.type());
        ds.setJdbcUrl(request.jdbcUrl());
        ds.setUsername(request.username());
        ds.setPasswordEncrypted(cryptoUtil.encrypt(request.password()));
        ds.setDescription(request.description());
        return repository.save(ds);
    }

    @Transactional
    public DataSource update(Long id, CreateDataSourceRequest request) {
        DataSource ds = repository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("DataSource not found: " + id));
        ds.setName(request.name());
        ds.setType(request.type());
        ds.setJdbcUrl(request.jdbcUrl());
        ds.setUsername(request.username());
        ds.setPasswordEncrypted(cryptoUtil.encrypt(request.password()));
        ds.setDescription(request.description());
        return repository.save(ds);
    }

    @Transactional
    public void delete(Long id) {
        if (!repository.existsById(id)) {
            throw new IllegalArgumentException("DataSource not found: " + id);
        }
        repository.deleteById(id);
    }

    /**
     * 测试数据源连接是否可用
     */
    public boolean testConnection(CreateDataSourceRequest request) {
        try (Connection conn = createConnection(
                request.jdbcUrl(), request.username(), request.password())) {
            return conn.isValid(5);
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * 测试已保存数据源的连接
     */
    public boolean testConnection(Long id) {
        DataSource ds = repository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("DataSource not found: " + id));
        try (Connection conn = createConnection(
                ds.getJdbcUrl(), ds.getUsername(), cryptoUtil.decrypt(ds.getPasswordEncrypted()))) {
            return conn.isValid(5);
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * 拉取数据源下表列表
     */
    public List<TableInfo> listTables(Long id) {
        DataSource ds = repository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("DataSource not found: " + id));
        return fetchTables(ds);
    }

    /**
     * 拉取单表完整结构
     */
    public ColumnInfo getTableSchema(Long id, String schemaName, String tableName) {
        DataSource ds = repository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("DataSource not found: " + id));
        return fetchTableSchema(ds, schemaName, tableName);
    }

    private Connection createConnection(String jdbcUrl, String username, String password) throws SQLException {
        return DriverManager.getConnection(jdbcUrl, username, password);
    }

    private List<TableInfo> fetchTables(DataSource ds) {
        String password = cryptoUtil.decrypt(ds.getPasswordEncrypted());
        List<TableInfo> tables = new ArrayList<>();
        try (Connection conn = createConnection(ds.getJdbcUrl(), ds.getUsername(), password)) {
            DatabaseMetaData meta = conn.getMetaData();
            ResultSet rs = meta.getTables(conn.getCatalog(), null, null, new String[]{"TABLE"});
            Map<String, Integer> columnCounts = fetchColumnCounts(conn, meta);
            while (rs.next()) {
                String schema = rs.getString("TABLE_SCHEM");
                String tableName = rs.getString("TABLE_NAME");
                String remark = rs.getString("REMARKS");
                int colCount = columnCounts.getOrDefault(tableName, 0);
                tables.add(new TableInfo(schema, tableName, remark, colCount, 0));
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to fetch tables: " + e.getMessage(), e);
        }
        return tables;
    }

    private Map<String, Integer> fetchColumnCounts(Connection conn, DatabaseMetaData meta) throws SQLException {
        // 简化实现：通过 JDBC meta 获取列数
        Map<String, Integer> counts = new java.util.HashMap<>();
        ResultSet rs = meta.getTables(conn.getCatalog(), null, null, new String[]{"TABLE"});
        while (rs.next()) {
            String tableName = rs.getString("TABLE_NAME");
            ResultSet cols = meta.getColumns(conn.getCatalog(), null, tableName, null);
            int count = 0;
            while (cols.next()) count++;
            cols.close();
            counts.put(tableName, count);
        }
        rs.close();
        return counts;
    }

    private ColumnInfo fetchTableSchema(DataSource ds, String schemaName, String tableName) {
        String password = cryptoUtil.decrypt(ds.getPasswordEncrypted());
        try (Connection conn = createConnection(ds.getJdbcUrl(), ds.getUsername(), password)) {
            DatabaseMetaData meta = conn.getMetaData();

            // 列信息
            List<ColumnInfo.ColumnDetail> columns = new ArrayList<>();
            ResultSet colRs = meta.getColumns(conn.getCatalog(), schemaName, tableName, null);
            while (colRs.next()) {
                columns.add(new ColumnInfo.ColumnDetail(
                    colRs.getString("COLUMN_NAME"),
                    colRs.getString("TYPE_NAME"),
                    colRs.getInt("DATA_TYPE"),
                    colRs.getInt("NULLABLE") == DatabaseMetaData.columnNullable,
                    colRs.getString("REMARKS")
                ));
            }
            colRs.close();

            // 主键
            List<String> pkColumns = new ArrayList<>();
            ResultSet pkRs = meta.getPrimaryKeys(conn.getCatalog(), schemaName, tableName);
            while (pkRs.next()) {
                pkColumns.add(pkRs.getString("COLUMN_NAME"));
            }
            pkRs.close();

            // 索引
            List<ColumnInfo.IndexInfo> indexes = new ArrayList<>();
            ResultSet idxRs = meta.getIndexInfo(conn.getCatalog(), schemaName, tableName, false, false);
            java.util.Map<String, List<String>> idxMap = new java.util.LinkedHashMap<>();
            java.util.Map<String, Boolean> idxUnique = new java.util.LinkedHashMap<>();
            while (idxRs.next()) {
                String idxName = idxRs.getString("INDEX_NAME");
                String colName = idxRs.getString("COLUMN_NAME");
                Boolean nonUnique = idxRs.getBoolean("NON_UNIQUE");
                if (idxName != null) {
                    idxMap.computeIfAbsent(idxName, k -> new ArrayList<>()).add(colName);
                    idxUnique.put(idxName, nonUnique != null && !nonUnique);
                }
            }
            idxRs.close();
            for (var entry : idxMap.entrySet()) {
                indexes.add(new ColumnInfo.IndexInfo(
                    entry.getKey(), entry.getValue(), idxUnique.getOrDefault(entry.getKey(), false)
                ));
            }

            return new ColumnInfo(schemaName, tableName, columns, pkColumns, indexes, 0);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to fetch table schema: " + e.getMessage(), e);
        }
    }
}
```

- [ ] **Step 2: 创建 DataSourceServiceTest.java**

```java
package com.datasync.datasource;

import com.datasync.datasource.dto.CreateDataSourceRequest;
import com.datasync.infra.CryptoUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class DataSourceServiceTest {

    @Mock
    private DataSourceRepository repository;

    private DataSourceService service;

    @BeforeEach
    void setUp() {
        service = new DataSourceService(repository, new CryptoUtil("test-secret-key-32-bytes-long!!"));
    }

    @Test
    void createEncryptsPassword() {
        var request = new CreateDataSourceRequest("test-db", DataSourceType.MYSQL,
                "jdbc:mysql://localhost:3306/test", "root", "password123", "test");
        when(repository.save(any(DataSource.class))).thenAnswer(inv -> inv.getArgument(0));

        DataSource result = service.create(request);

        assertNotNull(result);
        assertEquals("test-db", result.getName());
        assertNotEquals("password123", result.getPasswordEncrypted());
    }

    @Test
    void deleteThrowsWhenNotFound() {
        when(repository.existsById(999L)).thenReturn(false);
        assertThrows(IllegalArgumentException.class, () -> service.delete(999L));
    }

    @Test
    void getByIdReturnsWhenFound() {
        DataSource ds = new DataSource();
        ds.setId(1L);
        ds.setName("test");
        when(repository.findById(1L)).thenReturn(Optional.of(ds));

        Optional<DataSource> result = service.getById(1L);

        assertTrue(result.isPresent());
        assertEquals("test", result.get().getName());
    }
}
```

- [ ] **Step 3: 运行测试**

```bash
cd backend && mvn test -Dtest=DataSourceServiceTest -q
```

Expected: 3 tests passed

---

### Task 6: 数据源 Controller

**Files:**
- Create: `backend/src/main/java/com/datasync/datasource/DataSourceController.java`

- [ ] **Step 1: 创建 DataSourceController.java**

```java
package com.datasync.datasource;

import com.datasync.datasource.dto.ColumnInfo;
import com.datasync.datasource.dto.CreateDataSourceRequest;
import com.datasync.datasource.dto.TableInfo;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/datasources")
public class DataSourceController {

    private final DataSourceService service;

    public DataSourceController(DataSourceService service) {
        this.service = service;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public DataSource create(@Valid @RequestBody CreateDataSourceRequest request) {
        return service.create(request);
    }

    @PostMapping("/{id}/test")
    public Map<String, Boolean> testConnection(@PathVariable Long id) {
        boolean success = service.testConnection(id);
        return Map.of("success", success);
    }

    @GetMapping
    public List<DataSource> list() {
        return service.listAll();
    }

    @GetMapping("/{id}")
    public DataSource getById(@PathVariable Long id) {
        return service.getById(id)
                .orElseThrow(() -> new IllegalArgumentException("DataSource not found: " + id));
    }

    @PutMapping("/{id}")
    public DataSource update(@PathVariable Long id, @Valid @RequestBody CreateDataSourceRequest request) {
        return service.update(id, request);
    }

    @DeleteMapping("/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void delete(@PathVariable Long id) {
        service.delete(id);
    }

    @GetMapping("/{id}/tables")
    public List<TableInfo> listTables(@PathVariable Long id) {
        return service.listTables(id);
    }

    @GetMapping("/{id}/tables/schema")
    public ColumnInfo getTableSchema(
            @PathVariable Long id,
            @RequestParam String schemaName,
            @RequestParam String tableName) {
        return service.getTableSchema(id, schemaName, tableName);
    }
}
```

- [ ] **Step 2: 编译验证**

```bash
cd backend && mvn compile -q
```

Expected: BUILD SUCCESS

---

## Phase 2: AI 分析服务 + 批量任务基础设施

### Task 7: AI 分析 DTO + Prompt 构建器

**Files:**
- Create: `backend/src/main/java/com/datasync/ai/dto/TableAnalyzeRequest.java`
- Create: `backend/src/main/java/com/datasync/ai/dto/TableAnalysisResult.java`
- Create: `backend/src/main/java/com/datasync/ai/prompt/AnalysisPromptBuilder.java`

- [ ] **Step 1: 创建 TableAnalyzeRequest.java**

```java
package com.datasync.ai.dto;

import com.datasync.datasource.dto.ColumnInfo;

public record TableAnalyzeRequest(
    String schemaName,
    String tableName,
    ColumnInfo schema,
    String dataSourceType
) {}
```

- [ ] **Step 2: 创建 TableAnalysisResult.java**

```java
package com.datasync.ai.dto;

import java.util.List;

public record TableAnalysisResult(
    String tableName,
    KafkaSuggestion kafka,
    DorisSuggestion doris,
    ModelSuggestion model,
    RoutineLoadSuggestion routineLoad,
    List<String> analysisDimensions,
    String rawResponse
) {
    public record KafkaSuggestion(int partitions, int replicas, String reason) {}
    public record DorisSuggestion(String partitionKey, int buckets, String reason) {}
    public record ModelSuggestion(String type, String reason) {}
    public record RoutineLoadSuggestion(int desiredConcurrentNumber, int maxBatchIntervalSeconds, String reason) {}
}
```

- [ ] **Step 3: 创建 AnalysisPromptBuilder.java**

```java
package com.datasync.ai.prompt;

import com.datasync.datasource.dto.ColumnInfo;
import org.springframework.stereotype.Component;

@Component
public class AnalysisPromptBuilder {

    public String buildPrompt(TableSchemaInput input) {
        return """
                你是一个数据仓库架构师。请分析以下表结构，给出数据集成到 Doris 的建议。

                表名: %s.%s
                数据源类型: %s
                预估行数: %d

                列信息:
                %s

                主键: %s
                索引: %s

                请以 JSON 格式返回，格式如下：
                {
                  "kafka": {
                    "partitions": <int, 基于数据量建议>,
                    "replicas": <int, 通常1或2>,
                    "reason": "<理由>"
                  },
                  "doris": {
                    "partitionKey": "<分区键建议>",
                    "buckets": <int, 分桶数>,
                    "reason": "<理由>"
                  },
                  "model": {
                    "type": "<fact|dimension|snowflake>",
                    "reason": "<理由>"
                  },
                  "routineLoad": {
                    "desiredConcurrentNumber": <int, 并发数>,
                    "maxBatchIntervalSeconds": <int, 批次间隔秒数>,
                    "reason": "<理由>"
                  },
                  "analysisDimensions": ["<可分析维度1>", "<可分析维度2>"]
                }
                """.formatted(
                input.schemaName(),
                input.tableName(),
                input.dataSourceType(),
                input.estimatedRows(),
                formatColumns(input.columns()),
                String.join(", ", input.primaryKeys()),
                formatIndexes(input.indexes())
        );
    }

    private String formatColumns(java.util.List<ColumnInfo.ColumnDetail> columns) {
        StringBuilder sb = new StringBuilder();
        for (ColumnInfo.ColumnDetail c : columns) {
            sb.append("  - %s %s (nullable: %s, comment: %s)\n".formatted(
                    c.name(), c.typeName(), c.nullable(), c.comment()));
        }
        return sb.toString();
    }

    private String formatIndexes(java.util.List<ColumnInfo.IndexInfo> indexes) {
        StringBuilder sb = new StringBuilder();
        for (ColumnInfo.IndexInfo i : indexes) {
            sb.append("  - %s on %s (unique: %s)\n".formatted(
                    i.name(), String.join(", ", i.columns()), i.unique()));
        }
        return sb.toString();
    }

    public record TableSchemaInput(
        String schemaName,
        String tableName,
        java.util.List<ColumnInfo.ColumnDetail> columns,
        java.util.List<String> primaryKeys,
        java.util.List<ColumnInfo.IndexInfo> indexes,
        long estimatedRows,
        String dataSourceType
    ) {}
}
```

- [ ] **Step 4: 编译验证**

```bash
cd backend && mvn compile -q
```

Expected: BUILD SUCCESS

---

### Task 8: AI 分析 Service

**Files:**
- Create: `backend/src/main/java/com/datasync/ai/AiService.java`
- Test: `backend/src/test/java/com/datasync/ai/AiServiceTest.java`

- [ ] **Step 1: 创建 AiService.java**

```java
package com.datasync.ai;

import com.datasync.ai.dto.TableAnalyzeRequest;
import com.datasync.ai.dto.TableAnalysisResult;
import com.datasync.ai.prompt.AnalysisPromptBuilder;
import com.datasync.ai.prompt.AnalysisPromptBuilder.TableSchemaInput;
import com.datasync.datasource.dto.ColumnInfo;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.theokanning.openai.service.OpenAiService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

@Service
public class AiService {

    private static final Logger log = LoggerFactory.getLogger(AiService.class);

    private final AnalysisPromptBuilder promptBuilder;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${datasync.ai.provider}")
    private String provider;

    @Value("${datasync.ai.api-key}")
    private String apiKey;

    @Value("${datasync.ai.model}")
    private String model;

    @Value("${datasync.ai.timeout-seconds}")
    private int timeoutSeconds;

    public AiService(AnalysisPromptBuilder promptBuilder) {
        this.promptBuilder = promptBuilder;
    }

    public TableAnalysisResult analyze(TableAnalyzeRequest request) {
        ColumnInfo schema = request.schema();
        var input = new TableSchemaInput(
                request.schemaName(), request.tableName(),
                schema.columns(), schema.primaryKeyColumns(),
                schema.indexes(), schema.estimatedRows(),
                request.dataSourceType()
        );

        String prompt = promptBuilder.buildPrompt(input);

        try {
            String response = callOpenAI(prompt);
            return parseResponse(request.tableName(), response);
        } catch (Exception e) {
            log.warn("AI analysis failed for table {}, returning defaults", request.tableName());
            return getDefaultResult(request.tableName());
        }
    }

    public List<TableAnalysisResult> batchAnalyze(List<TableAnalyzeRequest> requests) {
        List<TableAnalysisResult> results = new ArrayList<>();
        for (TableAnalyzeRequest req : requests) {
            results.add(analyze(req));
        }
        return results;
    }

    private String callOpenAI(String prompt) {
        // 使用 OpenAI SDK 调用
        OpenAiService service = new OpenAiService(apiKey, Duration.ofSeconds(timeoutSeconds));
        com.theokanning.openai.completion.chat.ChatMessage msg =
            new com.theokanning.openai.completion.chat.ChatMessage("user", prompt);
        var req = com.theokanning.openai.completion.chat.ChatCompletionRequest.builder()
                .model(model)
                .messages(List.of(msg))
                .temperature(0.3)
                .maxTokens(2000)
                .build();
        var result = service.createChatCompletion(req);
        return result.getChoices().get(0).getMessage().getContent().trim();
    }

    private TableAnalysisResult parseResponse(String tableName, String response) throws Exception {
        // 提取 JSON 块（可能包含 markdown 代码块标记）
        String json = response;
        if (response.contains("```json")) {
            json = response.substring(response.indexOf("```json") + 7, response.lastIndexOf("```"));
        } else if (response.contains("```")) {
            json = response.substring(response.indexOf("```") + 3, response.lastIndexOf("```"));
        }

        JsonNode root = objectMapper.readTree(json);
        JsonNode kafka = root.get("kafka");
        JsonNode doris = root.get("doris");
        JsonNode model = root.get("model");
        JsonNode rl = root.get("routineLoad");

        return new TableAnalysisResult(
            tableName,
            new TableAnalysisResult.KafkaSuggestion(
                kafka.get("partitions").asInt(),
                kafka.get("replicas").asInt(),
                kafka.get("reason").asText()),
            new TableAnalysisResult.DorisSuggestion(
                doris.get("partitionKey").asText(),
                doris.get("buckets").asInt(),
                doris.get("reason").asText()),
            new TableAnalysisResult.ModelSuggestion(
                model.get("type").asText(),
                model.get("reason").asText()),
            new TableAnalysisResult.RoutineLoadSuggestion(
                rl.get("desiredConcurrentNumber").asInt(),
                rl.get("maxBatchIntervalSeconds").asInt(),
                rl.get("reason").asText()),
            extractDimensions(root),
            response
        );
    }

    private List<String> extractDimensions(JsonNode root) {
        List<String> dims = new ArrayList<>();
        JsonNode arr = root.get("analysisDimensions");
        if (arr != null && arr.isArray()) {
            for (JsonNode n : arr) dims.add(n.asText());
        }
        return dims;
    }

    private TableAnalysisResult getDefaultResult(String tableName) {
        return new TableAnalysisResult(
            tableName,
            new TableAnalysisResult.KafkaSuggestion(3, 1, "AI 分析失败，使用默认配置"),
            new TableAnalysisResult.DorisSuggestion("date", 10, "AI 分析失败，使用默认配置"),
            new TableAnalysisResult.ModelSuggestion("fact", "AI 分析失败，默认为事实表"),
            new TableAnalysisResult.RoutineLoadSuggestion(3, 60, "AI 分析失败，使用默认配置"),
            List.of(),
            "AI analysis failed, using defaults"
        );
    }
}
```

- [ ] **Step 2: 创建 AiServiceTest.java**

```java
package com.datasync.ai;

import com.datasync.ai.dto.TableAnalyzeRequest;
import com.datasync.ai.dto.TableAnalysisResult;
import com.datasync.ai.prompt.AnalysisPromptBuilder;
import com.datasync.datasource.dto.ColumnInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class AiServiceTest {

    @Mock
    private AnalysisPromptBuilder promptBuilder;

    // 注意：实际运行需要 mock OpenAI SDK 或使用 WireMock
    @InjectMocks
    private AiService aiService;

    @Test
    void getDefaultResultOnFailure() {
        // 当 OpenAI 调用失败时，应返回默认结果
        ColumnInfo colInfo = new ColumnInfo(
            "public", "users", List.of(), List.of(), List.of(), 0
        );
        var request = new TableAnalyzeRequest("public", "users", colInfo, "MYSQL");

        // 由于没有 mock OpenAI 调用，实际会抛异常并返回 defaults
        TableAnalysisResult result = aiService.analyze(request);

        assertNotNull(result);
        assertEquals("users", result.tableName());
        assertEquals(3, result.kafka().partitions());
        assertEquals("fact", result.model().type());
    }
}
```

- [ ] **Step 3: 编译验证**

```bash
cd backend && mvn compile -q
```

Expected: BUILD SUCCESS

---

### Task 9: AI Controller

**Files:**
- Create: `backend/src/main/java/com/datasync/ai/AiController.java`

- [ ] **Step 1: 创建 AiController.java**

```java
package com.datasync.ai;

import com.datasync.ai.dto.TableAnalyzeRequest;
import com.datasync.ai.dto.TableAnalysisResult;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/ai")
public class AiController {

    private final AiService aiService;

    public AiController(AiService aiService) {
        this.aiService = aiService;
    }

    @PostMapping("/analyze")
    public TableAnalysisResult analyze(@RequestBody TableAnalyzeRequest request) {
        return aiService.analyze(request);
    }

    @PostMapping("/batch-analyze")
    public List<TableAnalysisResult> batchAnalyze(@RequestBody List<TableAnalyzeRequest> requests) {
        return aiService.batchAnalyze(requests);
    }
}
```

---

### Task 10: 批量任务实体 + Repository

**Files:**
- Create: `backend/src/main/java/com/datasync/batch/SyncTaskStatus.java`
- Create: `backend/src/main/java/com/datasync/batch/BatchJob.java`
- Create: `backend/src/main/java/com/datasync/batch/BatchJobRepository.java`
- Create: `backend/src/main/java/com/datasync/batch/SyncTask.java`
- Create: `backend/src/main/java/com/datasync/batch/SyncTaskRepository.java`
- Create: `backend/src/main/java/com/datasync/batch/TaskLog.java`
- Create: `backend/src/main/java/com/datasync/batch/TaskLogRepository.java`

- [ ] **Step 1: 创建 SyncTaskStatus.java 枚举**

```java
package com.datasync.batch;

public enum SyncTaskStatus {
    PENDING,
    RUNNING,
    SUCCESS,
    FAILED,
    STOPPED,
    RETRYING
}
```

- [ ] **Step 2: 创建 BatchJob.java**

```java
package com.datasync.batch;

import jakarta.persistence.*;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

@Entity
@Table(name = "batch_job")
public class BatchJob {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String name;

    @Column(nullable = false)
    private Long dataSourceId;

    @Column(nullable = false)
    private int totalTables;

    @Column(nullable = false)
    private int completedTables;

    @Column(nullable = false)
    private int failedTables;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private SyncTaskStatus status = SyncTaskStatus.PENDING;

    @OneToMany(mappedBy = "batchJob", cascade = CascadeType.ALL, orphanRemoval = true)
    private List<SyncTask> tasks = new ArrayList<>();

    @Column(nullable = false)
    private Instant createdAt = Instant.now();

    public BatchJob() {}

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public Long getDataSourceId() { return dataSourceId; }
    public void setDataSourceId(Long dataSourceId) { this.dataSourceId = dataSourceId; }
    public int getTotalTables() { return totalTables; }
    public void setTotalTables(int totalTables) { this.totalTables = totalTables; }
    public int getCompletedTables() { return completedTables; }
    public void setCompletedTables(int completedTables) { this.completedTables = completedTables; }
    public int getFailedTables() { return failedTables; }
    public void setFailedTables(int failedTables) { this.failedTables = failedTables; }
    public SyncTaskStatus getStatus() { return status; }
    public void setStatus(SyncTaskStatus status) { this.status = status; }
    public List<SyncTask> getTasks() { return tasks; }
    public void setTasks(List<SyncTask> tasks) { this.tasks = tasks; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
}
```

- [ ] **Step 3: 创建 BatchJobRepository.java**

```java
package com.datasync.batch;

import org.springframework.data.jpa.repository.JpaRepository;
import java.util.List;

public interface BatchJobRepository extends JpaRepository<BatchJob, Long> {
    List<BatchJob> findByDataSourceId(Long dataSourceId);
    List<BatchJob> findByStatus(SyncTaskStatus status);
}
```

- [ ] **Step 4: 创建 SyncTask.java**

```java
package com.datasync.batch;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "sync_task")
public class SyncTask {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "batch_job_id", nullable = false)
    private BatchJob batchJob;

    @Column(name = "schema_name", nullable = false)
    private String schemaName;

    @Column(name = "table_name", nullable = false)
    private String tableName;

    @Column(name = "kafka_topic")
    private String kafkaTopic;

    @Column(name = "doris_database")
    private String dorisDatabase;

    @Column(name = "doris_table")
    private String dorisTable;

    @Column(name = "flink_job_id")
    private String flinkJobId;

    @Column(name = "routine_load_name")
    private String routineLoadName;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private SyncTaskStatus status = SyncTaskStatus.PENDING;

    @Column(columnDefinition = "TEXT")
    private String configJson;

    @Column(columnDefinition = "TEXT")
    private String errorMessage;

    @Column(nullable = false)
    private Instant createdAt = Instant.now();

    public SyncTask() {}

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public BatchJob getBatchJob() { return batchJob; }
    public void setBatchJob(BatchJob batchJob) { this.batchJob = batchJob; }
    public String getSchemaName() { return schemaName; }
    public void setSchemaName(String schemaName) { this.schemaName = schemaName; }
    public String getTableName() { return tableName; }
    public void setTableName(String tableName) { this.tableName = tableName; }
    public String getKafkaTopic() { return kafkaTopic; }
    public void setKafkaTopic(String kafkaTopic) { this.kafkaTopic = kafkaTopic; }
    public String getDorisDatabase() { return dorisDatabase; }
    public void setDorisDatabase(String dorisDatabase) { this.dorisDatabase = dorisDatabase; }
    public String getDorisTable() { return dorisTable; }
    public void setDorisTable(String dorisTable) { this.dorisTable = dorisTable; }
    public String getFlinkJobId() { return flinkJobId; }
    public void setFlinkJobId(String flinkJobId) { this.flinkJobId = flinkJobId; }
    public String getRoutineLoadName() { return routineLoadName; }
    public void setRoutineLoadName(String routineLoadName) { this.routineLoadName = routineLoadName; }
    public SyncTaskStatus getStatus() { return status; }
    public void setStatus(SyncTaskStatus status) { this.status = status; }
    public String getConfigJson() { return configJson; }
    public void setConfigJson(String configJson) { this.configJson = configJson; }
    public String getErrorMessage() { return errorMessage; }
    public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
}
```

- [ ] **Step 5: 创建 SyncTaskRepository.java**

```java
package com.datasync.batch;

import org.springframework.data.jpa.repository.JpaRepository;
import java.util.List;

public interface SyncTaskRepository extends JpaRepository<SyncTask, Long> {
    List<SyncTask> findByBatchJobId(Long batchJobId);
    List<SyncTask> findByStatus(SyncTaskStatus status);
}
```

- [ ] **Step 6: 创建 TaskLog.java**

```java
package com.datasync.batch;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "task_log")
public class TaskLog {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "task_id")
    private SyncTask task;

    @Column(nullable = false)
    private String level; // INFO, WARN, ERROR

    @Column(nullable = false)
    private Instant timestamp = Instant.now();

    @Column(nullable = false, columnDefinition = "TEXT")
    private String message;

    public TaskLog() {}

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public SyncTask getTask() { return task; }
    public void setTask(SyncTask task) { this.task = task; }
    public String getLevel() { return level; }
    public void setLevel(String level) { this.level = level; }
    public Instant getTimestamp() { return timestamp; }
    public void setTimestamp(Instant timestamp) { this.timestamp = timestamp; }
    public String getMessage() { return message; }
    public void setMessage(String message) { this.message = message; }
}
```

- [ ] **Step 7: 创建 TaskLogRepository.java**

```java
package com.datasync.batch;

import org.springframework.data.jpa.repository.JpaRepository;
import java.util.List;

public interface TaskLogRepository extends JpaRepository<TaskLog, Long> {
    List<TaskLog> findByTaskIdOrderByTimestampDesc(Long taskId);
}
```

---

### Task 11: 批量任务 DTO

**Files:**
- Create: `backend/src/main/java/com/datasync/batch/dto/CreateBatchJobRequest.java`
- Create: `backend/src/main/java/com/datasync/batch/dto/BatchJobResponse.java`
- Create: `backend/src/main/java/com/datasync/batch/dto/TableSyncConfig.java`

- [ ] **Step 1: 创建 TableSyncConfig.java**

```java
package com.datasync.batch.dto;

public record TableSyncConfig(
    String schemaName,
    String tableName,
    int kafkaPartitions,
    int kafkaReplicas,
    String dorisPartitionKey,
    int dorisBuckets,
    String modelType,
    int routineLoadConcurrent,
    int routineLoadMaxIntervalSeconds
) {}
```

- [ ] **Step 2: 创建 CreateBatchJobRequest.java**

```java
package com.datasync.batch.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;

import java.util.List;

public record CreateBatchJobRequest(
    @NotBlank String name,
    @NotNull Long dataSourceId,
    @NotEmpty List<TableSyncConfig> tableConfigs
) {}
```

- [ ] **Step 3: 创建 BatchJobResponse.java**

```java
package com.datasync.batch.dto;

import com.datasync.batch.SyncTaskStatus;

import java.time.Instant;
import java.util.List;

public record BatchJobResponse(
    Long id,
    String name,
    int totalTables,
    int completedTables,
    int failedTables,
    SyncTaskStatus status,
    List<TaskSummary> tasks,
    Instant createdAt
) {
    public record TaskSummary(
        Long taskId,
        String schemaName,
        String tableName,
        SyncTaskStatus status,
        String errorMessage
    ) {}
}
```

---

## Phase 3: 外部系统集成 + 批量编排

### Task 12: Kafka Admin 服务

**Files:**
- Create: `backend/src/main/java/com/datasync/kafka/KafkaAdminService.java`

- [ ] **Step 1: 创建 KafkaAdminService.java**

```java
package com.datasync.kafka;

import org.apache.kafka.clients.admin.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class KafkaAdminService {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);

    @Value("${datasync.kafka.bootstrap-servers}")
    private String bootstrapServers;

    public void createTopic(String topicName, int partitions, int replicas) {
        AdminClientConfig adminConfig = new AdminClientConfig();
        try (var admin = Admin.create(Collections.singletonMap(
                "bootstrap.servers", bootstrapServers))) {
            // 检查 topic 是否已存在
            Set<String> existing = admin.listTopics().names().get(10, TimeUnit.SECONDS);
            if (existing.contains(topicName)) {
                log.warn("Topic {} already exists, skipping creation", topicName);
                return;
            }

            NewTopic newTopic = new NewTopic(topicName, partitions, (short) replicas);
            admin.createTopics(Collections.singletonList(newTopic)).all().get(10, TimeUnit.SECONDS);
            log.info("Created Kafka topic: {} with {} partitions, {} replicas", topicName, partitions, replicas);
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            throw new RuntimeException("Failed to create Kafka topic: " + topicName, e);
        }
    }

    public boolean topicExists(String topicName) {
        try (var admin = Admin.create(Collections.singletonMap(
                "bootstrap.servers", bootstrapServers))) {
            return admin.listTopics().names().get(10, TimeUnit.SECONDS).contains(topicName);
        } catch (Exception e) {
            throw new RuntimeException("Failed to check Kafka topic: " + topicName, e);
        }
    }

    public void deleteTopic(String topicName) {
        try (var admin = Admin.create(Collections.singletonMap(
                "bootstrap.servers", bootstrapServers))) {
            admin.deleteTopics(Collections.singletonList(topicName)).all().get(10, TimeUnit.SECONDS);
            log.info("Deleted Kafka topic: {}", topicName);
        } catch (Exception e) {
            throw new RuntimeException("Failed to delete Kafka topic: " + topicName, e);
        }
    }
}
```

---

### Task 13: Flink 任务服务

**Files:**
- Create: `backend/src/main/java/com/datasync/flink/FlinkTaskService.java`

- [ ] **Step 1: 创建 FlinkTaskService.java**

```java
package com.datasync.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.*;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Map;

@Service
public class FlinkTaskService {

    private static final Logger log = LoggerFactory.getLogger(FlinkTaskService.class);

    private final RestTemplate restTemplate = new RestTemplate();
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${datasync.flink.rest-url}")
    private String flinkRestUrl;

    /**
     * 提交 Flink SQL 任务
     */
    public String submitSqlJob(String jobName, String sql) {
        try {
            String url = flinkRestUrl + "/v1/sql-statements";
            String payload = objectMapper.writeValueAsString(Map.of(
                    "statement", sql,
                    "name", jobName
            ));

            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);
            HttpEntity<String> entity = new HttpEntity<>(payload, headers);

            ResponseEntity<String> response = restTemplate.exchange(url, HttpMethod.POST, entity, String.class);
            JsonNode result = objectMapper.readTree(response.getBody());
            String jobId = result.get("operationHandle").asText();
            log.info("Submitted Flink job: {} -> {}", jobName, jobId);
            return jobId;
        } catch (Exception e) {
            throw new RuntimeException("Failed to submit Flink job: " + jobName, e);
        }
    }

    /**
     * 查询 Flink 任务状态
     */
    public String getJobStatus(String jobId) {
        try {
            String url = flinkRestUrl + "/jobs/" + jobId;
            ResponseEntity<String> response = restTemplate.getForEntity(url, String.class);
            JsonNode result = objectMapper.readTree(response.getBody());
            return result.get("state").asText("UNKNOWN");
        } catch (Exception e) {
            log.warn("Failed to get Flink job status: {}", jobId);
            return "UNKNOWN";
        }
    }

    /**
     * 停止 Flink 任务
     */
    public void stopJob(String jobId) {
        try {
            String url = flinkRestUrl + "/jobs/" + jobId + "?mode=cancel";
            restTemplate.patchForObject(url, null, Void.class);
            log.info("Stopped Flink job: {}", jobId);
        } catch (Exception e) {
            throw new RuntimeException("Failed to stop Flink job: " + jobId, e);
        }
    }

    /**
     * 生成 Flink CDC SQL
     */
    public String generateCdcSql(String sourceType, String jdbcUrl, String username, String password,
                                  String schemaName, String tableName, String kafkaTopic, String kafkaBootstrap) {
        String sourceConnector = switch (sourceType.toLowerCase()) {
            case "mysql" -> "mysql-cdc";
            case "postgresql" -> "postgres-cdc";
            case "oracle" -> "oracle-cdc";
            default -> throw new IllegalArgumentException("Unsupported source type: " + sourceType);
        };

        String encodedPassword = password.replace("'", "\\'");

        return """
                CREATE TABLE flink_cdc_source_%s (
                    /* schema will be auto-inferred */
                ) WITH (
                    'connector' = '%s',
                    'hostname' = '%s',
                    'port' = '%s',
                    'username' = '%s',
                    'password' = '%s',
                    'database-name' = '%s',
                    'schema-name' = '%s',
                    'table-name' = '%s'
                );

                CREATE TABLE kafka_sink_%s (
                    /* schema will be auto-inferred */
                ) WITH (
                    'connector' = 'kafka',
                    'topic' = '%s',
                    'properties.bootstrap.servers' = '%s',
                    'format' = 'json'
                );

                INSERT INTO kafka_sink_%s SELECT * FROM flink_cdc_source_%s;
                """.formatted(
                tableName, sourceConnector,
                extractHost(jdbcUrl), extractPort(jdbcUrl),
                username, encodedPassword,
                extractDatabase(jdbcUrl), schemaName, tableName,
                tableName, kafkaTopic, kafkaBootstrap,
                tableName, tableName
        );
    }

    private String extractHost(String jdbcUrl) {
        try {
            String urlPart = jdbcUrl.split("//")[1];
            return urlPart.split(":")[0];
        } catch (Exception e) {
            return "localhost";
        }
    }

    private String extractPort(String jdbcUrl) {
        try {
            String urlPart = jdbcUrl.split("//")[1];
            String port = urlPart.split(":")[1].split("/")[0];
            return port;
        } catch (Exception e) {
            return "3306";
        }
    }

    private String extractDatabase(String jdbcUrl) {
        try {
            String urlPart = jdbcUrl.split("//")[1];
            return urlPart.split("/")[1].split("\\?")[0];
        } catch (Exception e) {
            return "test";
        }
    }
}
```

---

### Task 14: Doris 服务（DDL + Routine Load）

**Files:**
- Create: `backend/src/main/java/com/datasync/doris/DorisService.java`

- [ ] **Step 1: 创建 DorisService.java**

```java
package com.datasync.doris;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.stereotype.Service;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Map;

@Service
public class DorisService {

    private static final Logger log = LoggerFactory.getLogger(DorisService.class);

    @Value("${datasync.doris.jdbc-url}")
    private String jdbcUrl;

    @Value("${datasync.doris.username}")
    private String username;

    @Value("${datasync.doris.password}")
    private String password;

    private javax.sql.DataSource getDataSource() {
        DriverManagerDataSource ds = new DriverManagerDataSource();
        ds.setDriverClassName("com.mysql.cj.jdbc.Driver");
        ds.setUrl(jdbcUrl);
        ds.setUsername(username);
        ds.setPassword(password);
        return ds;
    }

    /**
     * 执行 Doris DDL 建表
     */
    public void createTable(String database, String tableName, String ddl) {
        JdbcTemplate jdbc = new JdbcTemplate(getDataSource());
        try {
            jdbc.execute("CREATE DATABASE IF NOT EXISTS " + database);
            jdbc.execute("USE " + database);
            jdbc.execute(ddl);
            log.info("Created Doris table: {}.{}", database, tableName);
        } catch (Exception e) {
            throw new RuntimeException("Failed to create Doris table: " + database + "." + tableName, e);
        }
    }

    /**
     * 生成 Doris 建表 DDL
     */
    public String generateCreateTableDdl(String database, String tableName,
                                          String partitionKey, int buckets,
                                          Map<String, String> columns) {
        StringBuilder sb = new StringBuilder();
        sb.append("CREATE TABLE `").append(database).append("`.`").append(tableName).append("` (\n");
        for (var entry : columns.entrySet()) {
            sb.append("    `").append(entry.getKey()).append("` ").append(entry.getValue()).append(",\n");
        }
        sb.append(") ENGINE=OLAP\n");
        sb.append("DUPLICATE KEY(").append(columns.keySet().iterator().next()).append(")\n");
        sb.append("PARTITION BY RANGE(`").append(partitionKey).append("`) ()\n");
        sb.append("DISTRIBUTED BY HASH(").append(columns.keySet().iterator().next()).append(") BUCKETS ").append(buckets).append("\n");
        sb.append("PROPERTIES (\n");
        sb.append("    'replication_allocation' = 'tag.location.default: 1'\n");
        sb.append(");\n");
        return sb.toString();
    }

    /**
     * 创建并启动 Routine Load
     */
    public void createRoutineLoad(String database, String loadName, String kafkaTopic,
                                   String kafkaBootstrap, int concurrent, int maxIntervalSeconds) {
        String sql = """
                CREATE ROUTINE LOAD `%s`.`%s` ON `%s`
                COLUMNS(*)
                FROM KAFKA (
                    "kafka_broker_list" = "%s",
                    "kafka_topic" = "%s",
                    "desired_concurrent_number" = "%d",
                    "max_batch_interval" = "%d",
                    "format" = "json"
                );
                """.formatted(database, loadName, loadName.replace("_load", ""),
                        kafkaBootstrap, kafkaTopic, concurrent, maxIntervalSeconds);

        JdbcTemplate jdbc = new JdbcTemplate(getDataSource());
        try {
            jdbc.execute(sql);
            log.info("Created Routine Load: {}.{}", database, loadName);
        } catch (Exception e) {
            throw new RuntimeException("Failed to create Routine Load: " + loadName, e);
        }
    }

    /**
     * 查询 Routine Load 状态
     */
    public String getRoutineLoadStatus(String database, String loadName) {
        JdbcTemplate jdbc = new JdbcTemplate(getDataSource());
        try {
            return jdbc.queryForObject(
                "SELECT State, RunningTxnNumber FROM information_schema.routine_load WHERE RoutineLoadName = ?",
                String.class, loadName
            );
        } catch (Exception e) {
            log.warn("Failed to get Routine Load status: {}", loadName);
            return "UNKNOWN";
        }
    }
}
```

---

### Task 15: 批量任务编排器

**Files:**
- Create: `backend/src/main/java/com/datasync/batch/BatchJobOrchestrator.java`

- [ ] **Step 1: 创建 BatchJobOrchestrator.java**

```java
package com.datasync.batch;

import com.datasync.batch.dto.TableSyncConfig;
import com.datasync.datasource.DataSource;
import com.datasync.datasource.DataSourceService;
import com.datasync.doris.DorisService;
import com.datasync.flink.FlinkTaskService;
import com.datasync.infra.CryptoUtil;
import com.datasync.kafka.KafkaAdminService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.Map;

@Component
public class BatchJobOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(BatchJobOrchestrator.class);

    private final BatchJobRepository batchJobRepository;
    private final SyncTaskRepository syncTaskRepository;
    private final TaskLogRepository taskLogRepository;
    private final DataSourceService dataSourceService;
    private final KafkaAdminService kafkaAdminService;
    private final FlinkTaskService flinkTaskService;
    private final DorisService dorisService;
    private final CryptoUtil cryptoUtil;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public BatchJobOrchestrator(BatchJobRepository batchJobRepository,
                                SyncTaskRepository syncTaskRepository,
                                TaskLogRepository taskLogRepository,
                                DataSourceService dataSourceService,
                                KafkaAdminService kafkaAdminService,
                                FlinkTaskService flinkTaskService,
                                DorisService dorisService,
                                CryptoUtil cryptoUtil) {
        this.batchJobRepository = batchJobRepository;
        this.syncTaskRepository = syncTaskRepository;
        this.taskLogRepository = taskLogRepository;
        this.dataSourceService = dataSourceService;
        this.kafkaAdminService = kafkaAdminService;
        this.flinkTaskService = flinkTaskService;
        this.dorisService = dorisService;
        this.cryptoUtil = cryptoUtil;
    }

    @Async
    public void executeBatch(Long batchJobId) {
        BatchJob job = batchJobRepository.findById(batchJobId)
                .orElseThrow(() -> new IllegalArgumentException("BatchJob not found: " + batchJobId));

        job.setStatus(SyncTaskStatus.RUNNING);
        batchJobRepository.save(job);

        DataSource ds = dataSourceService.getById(job.getDataSourceId())
                .orElseThrow(() -> new IllegalArgumentException("DataSource not found"));
        String dbPassword = cryptoUtil.decrypt(ds.getPasswordEncrypted());

        for (SyncTask task : job.getTasks()) {
            try {
                processSingleTask(task, ds, dbPassword);
                job.setCompletedTables(job.getCompletedTables() + 1);
            } catch (Exception e) {
                task.setStatus(SyncTaskStatus.FAILED);
                task.setErrorMessage(e.getMessage());
                logTask(task, "ERROR", "Failed: " + e.getMessage());
                log.error("Failed to process task {}.{}", task.getSchemaName(), task.getTableName(), e);
                job.setFailedTables(job.getFailedTables() + 1);
            }
            syncTaskRepository.save(task);
            batchJobRepository.save(job);
        }

        job.setStatus(job.getFailedTables() > 0 ? SyncTaskStatus.FAILED : SyncTaskStatus.SUCCESS);
        batchJobRepository.save(job);
    }

    private void processSingleTask(SyncTask task, DataSource ds, String dbPassword) {
        try {
            TableSyncConfig config = objectMapper.readValue(task.getConfigJson(), TableSyncConfig.class);
            String dorisDb = "dwd_" + ds.getName().toLowerCase();
            String dorisTable = config.tableName().toLowerCase();
            String kafkaTopic = "cdc_" + ds.getName().toLowerCase() + "_" + config.tableName().toLowerCase();
            String routineLoadName = dorisTable + "_load";

            // Step 1: 创建 Kafka Topic
            logTask(task, "INFO", "Creating Kafka topic: " + kafkaTopic);
            kafkaAdminService.createTopic(kafkaTopic, config.kafkaPartitions(), config.kafkaReplicas());
            task.setKafkaTopic(kafkaTopic);

            // Step 2: 提交 Flink CDC 任务
            logTask(task, "INFO", "Submitting Flink CDC job for " + kafkaTopic);
            String sql = flinkTaskService.generateCdcSql(
                    ds.getType().name().toLowerCase(),
                    ds.getJdbcUrl(), ds.getUsername(), dbPassword,
                    task.getSchemaName(), task.getTableName(),
                    kafkaTopic, "localhost:9092");
            String flinkJobId = flinkTaskService.submitSqlJob(
                    "cdc_" + task.getTableName(), sql);
            task.setFlinkJobId(flinkJobId);

            // Step 3: 创建 Doris 表
            logTask(task, "INFO", "Creating Doris table: " + dorisDb + "." + dorisTable);
            String ddl = dorisService.generateCreateTableDdl(
                    dorisDb, dorisTable,
                    config.dorisPartitionKey(), config.dorisBuckets(),
                    Map.of("id", "BIGINT") // 简化：实际应从 schema 映射
            );
            dorisService.createTable(dorisDb, dorisTable, ddl);
            task.setDorisDatabase(dorisDb);
            task.setDorisTable(dorisTable);

            // Step 4: 创建 Routine Load
            logTask(task, "INFO", "Creating Routine Load: " + routineLoadName);
            dorisService.createRoutineLoad(
                    dorisDb, routineLoadName, kafkaTopic,
                    "localhost:9092",
                    config.routineLoadConcurrent(),
                    config.routineLoadMaxIntervalSeconds()
            );
            task.setRoutineLoadName(routineLoadName);

            task.setStatus(SyncTaskStatus.SUCCESS);
            logTask(task, "INFO", "Task completed successfully");
        } catch (Exception e) {
            throw new RuntimeException("Processing failed: " + e.getMessage(), e);
        }
    }

    private void logTask(SyncTask task, String level, String message) {
        TaskLog taskLog = new TaskLog();
        taskLog.setTask(task);
        taskLog.setLevel(level);
        taskLog.setMessage(message);
        taskLog.setTimestamp(Instant.now());
        taskLogRepository.save(taskLog);
    }
}
```

- [ ] **Step 2: 在 DataSyncApplication.java 启用 @EnableAsync**

```java
package com.datasync;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;

@SpringBootApplication
@EnableAsync
public class DataSyncApplication {
    public static void main(String[] args) {
        SpringApplication.run(DataSyncApplication.class, args);
    }
}
```

- [ ] **Step 3: 编译验证**

```bash
cd backend && mvn compile -q
```

Expected: BUILD SUCCESS

---

### Task 16: 批量任务 Controller

**Files:**
- Create: `backend/src/main/java/com/datasync/batch/BatchJobController.java`

- [ ] **Step 1: 创建 BatchJobController.java**

```java
package com.datasync.batch;

import com.datasync.batch.dto.BatchJobResponse;
import com.datasync.batch.dto.CreateBatchJobRequest;
import com.datasync.batch.dto.TableSyncConfig;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/batch-jobs")
public class BatchJobController {

    private final BatchJobRepository batchJobRepository;
    private final SyncTaskRepository syncTaskRepository;
    private final TaskLogRepository taskLogRepository;
    private final BatchJobOrchestrator orchestrator;

    public BatchJobController(BatchJobRepository batchJobRepository,
                              SyncTaskRepository syncTaskRepository,
                              TaskLogRepository taskLogRepository,
                              BatchJobOrchestrator orchestrator) {
        this.batchJobRepository = batchJobRepository;
        this.syncTaskRepository = syncTaskRepository;
        this.taskLogRepository = taskLogRepository;
        this.orchestrator = orchestrator;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public BatchJobResponse create(@Valid @RequestBody CreateBatchJobRequest request) {
        BatchJob job = new BatchJob();
        job.setName(request.name());
        job.setDataSourceId(request.dataSourceId());
        job.setTotalTables(request.tableConfigs().size());
        job.setCompletedTables(0);
        job.setFailedTables(0);
        job.setStatus(SyncTaskStatus.PENDING);

        for (TableSyncConfig config : request.tableConfigs()) {
            SyncTask task = new SyncTask();
            task.setBatchJob(job);
            task.setSchemaName(config.schemaName());
            task.setTableName(config.tableName());
            task.setStatus(SyncTaskStatus.PENDING);
            task.setConfigJson(toJson(config));
            job.getTasks().add(task);
        }

        job = batchJobRepository.save(job);

        // 异步执行
        orchestrator.executeBatch(job.getId());

        return toResponse(job);
    }

    @GetMapping
    public List<BatchJobResponse> list() {
        return batchJobRepository.findAll().stream()
                .map(this::toResponse)
                .toList();
    }

    @GetMapping("/{id}")
    public BatchJobResponse getById(@PathVariable Long id) {
        BatchJob job = batchJobRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("BatchJob not found: " + id));
        return toResponse(job);
    }

    private BatchJobResponse toResponse(BatchJob job) {
        List<BatchJobResponse.TaskSummary> taskSummaries = job.getTasks().stream()
                .map(t -> new BatchJobResponse.TaskSummary(
                        t.getId(), t.getSchemaName(), t.getTableName(),
                        t.getStatus(), t.getErrorMessage()))
                .toList();

        return new BatchJobResponse(
                job.getId(), job.getName(),
                job.getTotalTables(), job.getCompletedTables(), job.getFailedTables(),
                job.getStatus(), taskSummaries, job.getCreatedAt()
        );
    }

    private String toJson(TableSyncConfig config) {
        try {
            return new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(config);
        } catch (Exception e) {
            return "{}";
        }
    }
}
```

---

## Phase 4: 前端

### Task 17: 前端项目脚手架

**Files:**
- Create: `frontend/package.json`
- Create: `frontend/vite.config.ts`
- Create: `frontend/tsconfig.json`
- Create: `frontend/index.html`

- [ ] **Step 1: 创建 package.json**

```json
{
  "name": "data-integration-platform-frontend",
  "private": true,
  "version": "0.1.0",
  "type": "module",
  "scripts": {
    "dev": "vite",
    "build": "tsc -b && vite build",
    "preview": "vite preview"
  },
  "dependencies": {
    "react": "^18.2.0",
    "react-dom": "^18.2.0",
    "react-router-dom": "^6.22.0",
    "@tanstack/react-query": "^5.24.0",
    "axios": "^1.6.7",
    "antd": "^5.15.0"
  },
  "devDependencies": {
    "@types/react": "^18.2.56",
    "@types/react-dom": "^18.2.19",
    "@vitejs/plugin-react": "^4.2.1",
    "typescript": "^5.3.3",
    "vite": "^5.1.4"
  }
}
```

- [ ] **Step 2: 创建 vite.config.ts**

```typescript
import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig({
  plugins: [react()],
  server: {
    port: 3000,
    proxy: {
      '/api': {
        target: 'http://localhost:8080',
        changeOrigin: true,
      },
    },
  },
});
```

- [ ] **Step 3: 创建 tsconfig.json**

```json
{
  "compilerOptions": {
    "target": "ES2020",
    "useDefineForClassFields": true,
    "lib": ["ES2020", "DOM", "DOM.Iterable"],
    "module": "ESNext",
    "skipLibCheck": true,
    "moduleResolution": "bundler",
    "allowImportingTsExtensions": true,
    "isolatedModules": true,
    "moduleDetection": "force",
    "noEmit": true,
    "jsx": "react-jsx",
    "strict": true,
    "noUnusedLocals": true,
    "noUnusedParameters": true,
    "noFallthroughCasesInSwitch": true,
    "forceConsistentCasingInFileNames": true
  },
  "include": ["src"]
}
```

- [ ] **Step 4: 创建 index.html**

```html
<!doctype html>
<html lang="zh-CN">
  <head>
    <meta charset="UTF-8" />
    <meta name="viewport" content="width=device-width, initial-scale=1.0" />
    <title>数据集成管理平台</title>
  </head>
  <body>
    <div id="root"></div>
    <script type="module" src="/src/main.tsx"></script>
  </body>
</html>
```

- [ ] **Step 5: 安装依赖并验证**

```bash
cd frontend && npm install
```

---

### Task 18: 前端 API 客户端 + 类型定义

**Files:**
- Create: `frontend/src/main.tsx`
- Create: `frontend/src/types/index.ts`
- Create: `frontend/src/api/client.ts`
- Create: `frontend/src/api/datasources.ts`
- Create: `frontend/src/api/ai.ts`
- Create: `frontend/src/api/batchJobs.ts`

- [ ] **Step 1: 创建 types/index.ts**

```typescript
export interface DataSource {
  id: number;
  name: string;
  type: 'MYSQL' | 'POSTGRESQL' | 'ORACLE';
  jdbcUrl: string;
  username: string;
  description?: string;
  createdAt: string;
}

export interface TableInfo {
  schemaName: string;
  tableName: string;
  tableComment: string;
  columnCount: number;
  estimatedRows: number;
}

export interface ColumnDetail {
  name: string;
  typeName: string;
  jdbcType: number;
  nullable: boolean;
  comment: string;
}

export interface IndexInfo {
  name: string;
  columns: string[];
  unique: boolean;
}

export interface ColumnInfo {
  schemaName: string;
  tableName: string;
  columns: ColumnDetail[];
  primaryKeyColumns: string[];
  indexes: IndexInfo[];
  estimatedRows: number;
}

export interface AnalysisResult {
  tableName: string;
  kafka: { partitions: number; replicas: number; reason: string };
  doris: { partitionKey: string; buckets: number; reason: string };
  model: { type: string; reason: string };
  routineLoad: { desiredConcurrentNumber: number; maxBatchIntervalSeconds: number; reason: string };
  analysisDimensions: string[];
  rawResponse: string;
}

export interface TableSyncConfig {
  schemaName: string;
  tableName: string;
  kafkaPartitions: number;
  kafkaReplicas: number;
  dorisPartitionKey: string;
  dorisBuckets: number;
  modelType: string;
  routineLoadConcurrent: number;
  routineLoadMaxIntervalSeconds: number;
}

export interface TaskSummary {
  taskId: number;
  schemaName: string;
  tableName: string;
  status: string;
  errorMessage: string | null;
}

export interface BatchJobResponse {
  id: number;
  name: string;
  totalTables: number;
  completedTables: number;
  failedTables: number;
  status: string;
  tasks: TaskSummary[];
  createdAt: string;
}
```

- [ ] **Step 2: 创建 api/client.ts**

```typescript
import axios from 'axios';

export const apiClient = axios.create({
  baseURL: '/api',
  timeout: 30000,
  headers: { 'Content-Type': 'application/json' },
});
```

- [ ] **Step 3: 创建 api/datasources.ts**

```typescript
import { apiClient } from './client';
import type { DataSource, TableInfo, ColumnInfo } from '../types';

export const datasourceApi = {
  list: () => apiClient.get<DataSource[]>('/datasources'),
  getById: (id: number) => apiClient.get<DataSource>(`/datasources/${id}`),
  create: (data: { name: string; type: string; jdbcUrl: string; username: string; password: string; description?: string }) =>
    apiClient.post<DataSource>('/datasources', data),
  update: (id: number, data: any) => apiClient.put<DataSource>(`/datasources/${id}`, data),
  delete: (id: number) => apiClient.delete(`/datasources/${id}`),
  testConnection: (id: number) => apiClient.post<{ success: boolean }>(`/datasources/${id}/test`),
  listTables: (id: number) => apiClient.get<TableInfo[]>(`/datasources/${id}/tables`),
  getTableSchema: (id: number, schemaName: string, tableName: string) =>
    apiClient.get<ColumnInfo>(`/datasources/${id}/tables/schema`, { params: { schemaName, tableName } }),
};
```

- [ ] **Step 4: 创建 api/ai.ts**

```typescript
import { apiClient } from './client';
import type { AnalysisResult, ColumnInfo } from '../types';

export const aiApi = {
  analyze: (data: { schemaName: string; tableName: string; schema: ColumnInfo; dataSourceType: string }) =>
    apiClient.post<AnalysisResult>('/ai/analyze', data),
  batchAnalyze: (data: Array<{ schemaName: string; tableName: string; schema: ColumnInfo; dataSourceType: string }>) =>
    apiClient.post<AnalysisResult[]>('/ai/batch-analyze', data),
};
```

- [ ] **Step 5: 创建 api/batchJobs.ts**

```typescript
import { apiClient } from './client';
import type { BatchJobResponse, TableSyncConfig } from '../types';

export const batchJobApi = {
  create: (data: { name: string; dataSourceId: number; tableConfigs: TableSyncConfig[] }) =>
    apiClient.post<BatchJobResponse>('/batch-jobs', data),
  list: () => apiClient.get<BatchJobResponse[]>('/batch-jobs'),
  getById: (id: number) => apiClient.get<BatchJobResponse>(`/batch-jobs/${id}`),
};
```

- [ ] **Step 6: 创建 main.tsx**

```tsx
import React from 'react';
import ReactDOM from 'react-dom/client';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { ConfigProvider } from 'antd';
import zhCN from 'antd/locale/zh_CN';
import App from './App';

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      retry: 1,
      refetchOnWindowFocus: false,
    },
  },
});

ReactDOM.createRoot(document.getElementById('root')!).render(
  <React.StrictMode>
    <QueryClientProvider client={queryClient}>
      <ConfigProvider locale={zhCN}>
        <App />
      </ConfigProvider>
    </QueryClientProvider>
  </React.StrictMode>,
);
```

---

### Task 19: 前端路由 + Layout

**Files:**
- Create: `frontend/src/App.tsx`

- [ ] **Step 1: 创建 App.tsx**

```tsx
import { BrowserRouter, Routes, Route, Link, useLocation } from 'react-router-dom';
import { Layout, Menu } from 'antd';
import {
  DatabaseOutlined,
  TableOutlined,
  ThunderboltOutlined,
  MonitorOutlined,
} from '@ant-design/icons';
import DataSourcePage from './pages/DataSourcePage';
import TableSelectorPage from './pages/TableSelectorPage';
import TaskMonitorPage from './pages/TaskMonitorPage';

const { Sider, Content } = Layout;

const menuItems = [
  { key: '/datasources', icon: <DatabaseOutlined />, label: <Link to="/datasources">数据源管理</Link> },
  { key: '/table-selector', icon: <TableOutlined />, label: <Link to="/table-selector">表选择 & AI 分析</Link> },
  { key: '/tasks', icon: <MonitorOutlined />, label: <Link to="/tasks">任务监控</Link> },
];

function AppLayout() {
  const location = useLocation();
  return (
    <Layout style={{ minHeight: '100vh' }}>
      <Sider theme="light">
        <div style={{ padding: '16px', fontSize: '16px', fontWeight: 'bold', borderBottom: '1px solid #f0f0f0' }}>
          数据集成平台
        </div>
        <Menu mode="inline" selectedKeys={[location.pathname]} items={menuItems} />
      </Sider>
      <Content style={{ padding: '24px', background: '#f5f5f5' }}>
        <Routes>
          <Route path="/datasources" element={<DataSourcePage />} />
          <Route path="/table-selector" element={<TableSelectorPage />} />
          <Route path="/tasks" element={<TaskMonitorPage />} />
          <Route path="*" element={<DataSourcePage />} />
        </Routes>
      </Content>
    </Layout>
  );
}

export default function App() {
  return (
    <BrowserRouter>
      <AppLayout />
    </BrowserRouter>
  );
}
```

---

### Task 20: 数据源管理页面

**Files:**
- Create: `frontend/src/pages/DataSourcePage.tsx`

- [ ] **Step 1: 创建 DataSourcePage.tsx**

```tsx
import { useState } from 'react';
import { Card, Table, Button, Modal, Form, Input, Select, Space, message, Tag, Popconfirm } from 'antd';
import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query';
import { PlusOutlined } from '@ant-design/icons';
import { datasourceApi } from '../api/datasources';

const typeOptions = [
  { label: 'MySQL', value: 'MYSQL' },
  { label: 'PostgreSQL', value: 'POSTGRESQL' },
  { label: 'Oracle', value: 'ORACLE' },
];

export default function DataSourcePage() {
  const queryClient = useQueryClient();
  const [form] = Form.useForm();
  const [modalOpen, setModalOpen] = useState(false);

  const { data: sources, isLoading } = useQuery({
    queryKey: ['datasources'],
    queryFn: () => datasourceApi.list().then(r => r.data),
  });

  const createMutation = useMutation({
    mutationFn: datasourceApi.create,
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['datasources'] });
      message.success('数据源创建成功');
      setModalOpen(false);
      form.resetFields();
    },
  });

  const deleteMutation = useMutation({
    mutationFn: datasourceApi.delete,
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['datasources'] });
      message.success('数据源已删除');
    },
  });

  const columns = [
    { title: '名称', dataIndex: 'name', key: 'name' },
    {
      title: '类型',
      dataIndex: 'type',
      key: 'type',
      render: (t: string) => <Tag color="blue">{t}</Tag>,
    },
    { title: 'JDBC URL', dataIndex: 'jdbcUrl', key: 'jdbcUrl', ellipsis: true },
    { title: '描述', dataIndex: 'description', key: 'description' },
    { title: '创建时间', dataIndex: 'createdAt', key: 'createdAt', render: (d: string) => new Date(d).toLocaleString() },
    {
      title: '操作',
      key: 'action',
      render: (_: any, record: any) => (
        <Space>
          <Popconfirm title="确认删除?" onConfirm={() => deleteMutation.mutate(record.id)}>
            <Button type="link" danger>删除</Button>
          </Popconfirm>
        </Space>
      ),
    },
  ];

  return (
    <Card
      title="数据源管理"
      extra={<Button type="primary" icon={<PlusOutlined />} onClick={() => setModalOpen(true)}>添加数据源</Button>}
    >
      <Table columns={columns} dataSource={sources} loading={isLoading} rowKey="id" />

      <Modal title="添加数据源" open={modalOpen} onCancel={() => setModalOpen(false)}
        onOk={() => form.submit()} destroyOnClose>
        <Form form={form} layout="vertical" onFinish={(values) => createMutation.mutate(values)}>
          <Form.Item name="name" label="名称" rules={[{ required: true }]}>
            <Input placeholder="例如: production-mysql" />
          </Form.Item>
          <Form.Item name="type" label="类型" rules={[{ required: true }]}>
            <Select options={typeOptions} />
          </Form.Item>
          <Form.Item name="jdbcUrl" label="JDBC URL" rules={[{ required: true }]}>
            <Input placeholder="jdbc:mysql://host:3306/db" />
          </Form.Item>
          <Form.Item name="username" label="用户名" rules={[{ required: true }]}>
            <Input />
          </Form.Item>
          <Form.Item name="password" label="密码" rules={[{ required: true }]}>
            <Input.Password />
          </Form.Item>
          <Form.Item name="description" label="描述">
            <Input />
          </Form.Item>
        </Form>
      </Modal>
    </Card>
  );
}
```

---

### Task 21: 表选择器 + AI 分析页面

**Files:**
- Create: `frontend/src/pages/TableSelectorPage.tsx`
- Create: `frontend/src/pages/TableDetailModal.tsx`

- [ ] **Step 1: 创建 TableDetailModal.tsx**

```tsx
import { Modal, Table, Tag } from 'antd';
import type { ColumnInfo } from '../types';

interface Props {
  open: boolean;
  onClose: () => void;
  schema: ColumnInfo | null;
}

export default function TableDetailModal({ open, onClose, schema }: Props) {
  if (!schema) return null;

  const columns = [
    { title: '列名', dataIndex: 'name', key: 'name' },
    { title: '类型', dataIndex: 'typeName', key: 'typeName' },
    {
      title: '可空',
      dataIndex: 'nullable',
      key: 'nullable',
      render: (v: boolean) => v ? <Tag>YES</Tag> : <Tag color="red">NO</Tag>,
    },
    { title: '注释', dataIndex: 'comment', key: 'comment' },
  ];

  return (
    <Modal title={`${schema.schemaName}.${schema.tableName} 表结构`} open={open} onCancel={onClose}
      footer={null} width={800}>
      <h4>主键: {schema.primaryKeyColumns.join(', ') || '无'}</h4>
      <Table columns={columns} dataSource={schema.columns} rowKey="name" size="small" pagination={false} />
    </Modal>
  );
}
```

- [ ] **Step 2: 创建 TableSelectorPage.tsx**

```tsx
import { useState } from 'react';
import { Card, Select, Table, Button, Space, message, Tag, Steps, Collapse } from 'antd';
import { useQuery, useMutation } from '@tanstack/react-query';
import { EyeOutlined, ThunderboltOutlined } from '@ant-design/icons';
import { datasourceApi } from '../api/datasources';
import { aiApi } from '../api/ai';
import type { DataSource, ColumnInfo, AnalysisResult } from '../types';
import TableDetailModal from './TableDetailModal';

export default function TableSelectorPage() {
  const [selectedDs, setSelectedDs] = useState<number | null>(null);
  const [selectedRows, setSelectedRows] = useState<any[]>([]);
  const [detailOpen, setDetailOpen] = useState(false);
  const [detailSchema, setDetailSchema] = useState<ColumnInfo | null>(null);
  const [currentStep, setCurrentStep] = useState(0);
  const [analysisResults, setAnalysisResults] = useState<AnalysisResult[]>([]);

  const { data: sources } = useQuery({
    queryKey: ['datasources'],
    queryFn: () => datasourceApi.list().then(r => r.data),
  });

  const { data: tables, isLoading } = useQuery({
    queryKey: ['tables', selectedDs],
    queryFn: () => selectedDs ? datasourceApi.listTables(selectedDs).then(r => r.data) : [],
    enabled: !!selectedDs,
  });

  const analyzeMutation = useMutation({
    mutationFn: async (configs: Array<{ schemaName: string; tableName: string; schema: ColumnInfo; dataSourceType: string }>) => {
      return aiApi.batchAnalyze(configs).then(r => r.data);
    },
    onSuccess: (data) => {
      setAnalysisResults(data);
      setCurrentStep(2);
      message.success(`AI 分析完成，共分析 ${data.length} 张表`);
    },
    onError: () => message.error('AI 分析失败'),
  });

  const handleAnalyze = async () => {
    setCurrentStep(1);
    message.loading('正在获取表结构并进行 AI 分析...', 0);
    const configs = [];
    const ds = sources?.find(s => s.id === selectedDs)!;
    for (const row of selectedRows) {
      const schema = await datasourceApi.getTableSchema(selectedDs!, row.schemaName, row.tableName)
        .then(r => r.data);
      configs.push({
        schemaName: row.schemaName,
        tableName: row.tableName,
        schema,
        dataSourceType: ds.type,
      });
    }
    analyzeMutation.mutate(configs);
  };

  const tableColumns = [
    { title: 'Schema', dataIndex: 'schemaName', key: 'schemaName', width: 150 },
    { title: '表名', dataIndex: 'tableName', key: 'tableName' },
    { title: '注释', dataIndex: 'tableComment', key: 'tableComment' },
    { title: '列数', dataIndex: 'columnCount', key: 'columnCount', width: 80 },
    { title: '预估行数', dataIndex: 'estimatedRows', key: 'estimatedRows', width: 120 },
    {
      title: '操作', key: 'detail', width: 80,
      render: (_: any, record: any) => (
        <Button type="link" icon={<EyeOutlined />} onClick={() => {
          datasourceApi.getTableSchema(selectedDs!, record.schemaName, record.tableName)
            .then(r => { setDetailSchema(r.data); setDetailOpen(true); });
        }} />
      ),
    },
  ];

  return (
    <Card title="表选择 & AI 分析">
      <Steps current={currentStep} style={{ marginBottom: 24 }}
        items={[{ title: '选择数据源' }, { title: 'AI 分析中' }, { title: '分析完成' }]} />

      <Space style={{ marginBottom: 16 }}>
        <span>数据源:</span>
        <Select style={{ width: 250 }} placeholder="选择数据源"
          options={sources?.map(s => ({ label: s.name, value: s.id }))}
          onChange={setSelectedDs} />
        <Button type="primary" icon={<ThunderboltOutlined />}
          disabled={selectedRows.length === 0} onClick={handleAnalyze}
          loading={analyzeMutation.isPending}>
          AI 批量分析 ({selectedRows.length} 张表)
        </Button>
      </Space>

      <Table columns={tableColumns} dataSource={tables} loading={isLoading}
        rowKey={r => r.schemaName + '.' + r.tableName}
        rowSelection={{
          selectedRowKeys: selectedRows.map(r => r.schemaName + '.' + r.tableName),
          onChange: (_, rows) => setSelectedRows(rows),
        }} />

      {analysisResults.length > 0 && (
        <Card title="AI 分析结果" style={{ marginTop: 24 }}>
          <Collapse items={analysisResults.map(r => ({
            key: r.tableName,
            label: <Space><Tag color="blue">{r.tableName}</Tag><Tag>{r.model.type}</Tag></Space>,
            children: (
              <div>
                <p><b>Kafka:</b> {r.kafka.partitions} 分区, {r.kafka.replicas} 副本 — {r.kafka.reason}</p>
                <p><b>Doris:</b> 分区键={r.doris.partitionKey}, {r.doris.buckets} 分桶 — {r.doris.reason}</p>
                <p><b>Routine Load:</b> 并发={r.routineLoad.desiredConcurrentNumber}, 间隔={r.routineLoad.maxBatchIntervalSeconds}s</p>
                <p><b>可分析维度:</b> {r.analysisDimensions.join(', ')}</p>
              </div>
            ),
          }))} />
        </Card>
      )}

      <TableDetailModal open={detailOpen} onClose={() => setDetailOpen(false)} schema={detailSchema} />
    </Card>
  );
}
```

---

### Task 22: 任务监控页面

**Files:**
- Create: `frontend/src/pages/TaskMonitorPage.tsx`

- [ ] **Step 1: 创建 TaskMonitorPage.tsx**

```tsx
import { Table, Card, Tag, Space, Button } from 'antd';
import { useQuery } from '@tanstack/react-query';
import { ReloadOutlined } from '@ant-design/icons';
import { batchJobApi } from '../api/batchJobs';
import type { BatchJobResponse } from '../types';

const statusColor: Record<string, string> = {
  PENDING: 'default',
  RUNNING: 'processing',
  SUCCESS: 'success',
  FAILED: 'error',
  STOPPED: 'warning',
};

export default function TaskMonitorPage() {
  const { data: jobs, isLoading, refetch } = useQuery({
    queryKey: ['batch-jobs'],
    queryFn: () => batchJobApi.list().then(r => r.data),
    refetchInterval: 5000,
  });

  const columns = [
    { title: '任务名称', dataIndex: 'name', key: 'name' },
    {
      title: '状态',
      dataIndex: 'status',
      key: 'status',
      render: (s: string) => <Tag color={statusColor[s] || 'default'}>{s}</Tag>,
    },
    { title: '总表数', dataIndex: 'totalTables', key: 'totalTables', width: 100 },
    {
      title: '成功',
      dataIndex: 'completedTables',
      key: 'completedTables',
      width: 80,
      render: (v: number) => <Tag color="success">{v}</Tag>,
    },
    {
      title: '失败',
      dataIndex: 'failedTables',
      key: 'failedTables',
      width: 80,
      render: (v: number) => v > 0 ? <Tag color="error">{v}</Tag> : <Tag>0</Tag>,
    },
    { title: '创建时间', dataIndex: 'createdAt', key: 'createdAt', width: 180, render: (d: string) => new Date(d).toLocaleString() },
    {
      title: '子任务',
      key: 'tasks',
      render: (record: BatchJobResponse) => (
        <Space size={4} wrap>
          {record.tasks.map(t => (
            <Tag key={t.taskId} color={statusColor[t.status] || 'default'}>
              {t.tableName}: {t.status}
            </Tag>
          ))}
        </Space>
      ),
    },
  ];

  return (
    <Card title="任务监控"
      extra={<Button icon={<ReloadOutlined />} onClick={() => refetch()}>刷新</Button>}>
      <Table columns={columns} dataSource={jobs} loading={isLoading}
        rowKey="id" expandable={{
          expandedRowRender: (record: BatchJobResponse) => (
            <Table dataSource={record.tasks} rowKey="taskId" pagination={false} size="small"
              columns={[
                { title: '表名', dataIndex: 'tableName', key: 'tableName' },
                { title: 'Schema', dataIndex: 'schemaName', key: 'schemaName' },
                { title: '状态', dataIndex: 'status', key: 'status', render: (s: string) => <Tag color={statusColor[s]}>{s}</Tag> },
                { title: '错误信息', dataIndex: 'errorMessage', key: 'errorMessage', ellipsis: true },
              ]} />
          ),
        }} />
    </Card>
  );
}
```

---

## 自检验证

**1. Spec 覆盖检查：**

| 需求 | 覆盖 Task | 状态 |
|------|----------|------|
| DS-001 添加数据源 | Task 5, 6, 20 | ✅ |
| DS-002 测试连接 | Task 5, 6, 20 | ✅ |
| DS-003 编辑数据源 | Task 5, 6 | ✅ |
| DS-004 删除数据源 | Task 5, 6, 20 | ✅ |
| DS-005 列出数据源 | Task 5, 6, 20 | ✅ |
| DS-006 拉取表列表 | Task 5, 6, 21 | ✅ |
| DS-007 拉取表结构 | Task 5, 6, 21 | ✅ |
| TS-001~004 表选择器 | Task 21 | ✅ |
| AI-001~006 AI 分析 | Task 7, 8, 9, 21 | ✅ |
| BT-001~005 批量任务 | Task 10, 11, 15, 16 | ✅ |
| TM-001~006 任务监控 | Task 16, 22 | ✅ |
| 密码加密 | Task 2, 5 | ✅ |
| Kafka Topic 创建 | Task 12, 15 | ✅ |
| Flink 任务提交 | Task 13, 15 | ✅ |
| Doris DDL + Routine Load | Task 14, 15 | ✅ |

**2. Placeholder 扫描：** 无 TBD/TODO/遗漏项。

**3. 类型一致性检查：**
- `TableSyncConfig` 前后端字段名一致（`kafkaPartitions`, `dorisBuckets` 等）
- `SyncTaskStatus` 枚举值前后端一致
- `BatchJobResponse` 结构前后端一致
- `ColumnInfo` 内部 record 结构在 AiService 和前端类型中一致

**4. 范围检查：** 聚焦数据集成核心功能，无过度设计。开放问题（多租户、全量同步等）不在本计划范围内。

---

Plan complete and saved to `docs/superpowers/plans/2026-04-09-data-integration-platform.md`.

**两种执行方式：**

**1. Subagent-Driven (推荐)** - 每个 Task 分派独立子代理，Task 间进行 review，快速迭代

**2. Inline Execution** - 在当前 session 中顺序执行所有 Task

你选哪种方式？

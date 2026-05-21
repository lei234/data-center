# 数据集成管理平台 (Data Integration Management Platform)

一键式 OLTP → Apache Doris 数据同步平台。通过 AI 分析自动生成最优配置，将 MySQL、PostgreSQL、Oracle 的数据经由 Flink CDC → Kafka → Doris Routine Load 管道实时同步到 Apache Doris。

---

## 架构概览

```
┌─────────────┐     ┌──────────────┐     ┌─────────┐     ┌──────────────┐
│  OLTP 源库   │────▶│  Flink CDC   │────▶│  Kafka  │────▶│ Apache Doris │
│ MySQL/PG/ORA │     │  (变更捕获)   │     │ (消息队列)│     │  (OLAP 仓库)  │
└─────────────┘     └──────────────┘     └─────────┘     └──────────────┘
                           ▲                                     │
                           │         ┌──────────────┐            │
                           └─────────│  Spring Boot  │◀──────────┘
                                     │  (编排调度)    │
                                     └──────┬───────┘
                                            │
                                     ┌──────┴───────┐
                                     │  React SPA   │
                                     │  (管理界面)   │
                                     └──────────────┘
```

## 功能特性

- **数据源管理** — 连接 MySQL、PostgreSQL、Oracle 数据库，浏览表结构与元数据
- **AI 智能分析** — 调用 LLM 分析表结构，自动给出 Kafka 分区/副本数、Doris 分区键/分桶数、数据模型类型、Routine Load 参数建议
- **一键同步** — 提交批量任务后自动完成：创建 Kafka Topic → 提交 Flink CDC 作业 → 创建 Doris 表 → 创建 Routine Load
- **任务监控** — 实时查看批处理任务进度，支持任务级状态追踪和错误日志

## 技术栈

| 层次 | 技术 |
|------|------|
| **后端** | Java 17, Spring Boot 3.2.4, Spring Data JPA |
| **前端** | React 18, TypeScript 5, Ant Design 5, TanStack React Query |
| **构建** | Maven 3.9 (后端), Vite 5 (前端) |
| **元数据库** | H2 (开发) / MySQL (生产) |
| **外部服务** | Apache Kafka, Apache Flink, Apache Doris |
| **AI** | OpenAI 兼容 API |

## 项目结构

```
data-center/
├── backend/                          # Spring Boot 后端
│   ├── pom.xml
│   └── src/main/java/com/datasync/
│       ├── DataSyncApplication.java  # 应用入口
│       ├── datasource/               # 数据源管理模块
│       ├── ai/                       # AI 分析模块
│       ├── kafka/                    # Kafka Admin 集成
│       ├── flink/                    # Flink REST API 集成
│       ├── doris/                    # Doris DDL & Routine Load 集成
│       ├── batch/                    # 批量任务编排
│       └── infra/                    # 加密、异常处理等基础设施
├── frontend/                         # React 前端
│   └── src/
│       ├── pages/                    # 页面组件
│       │   ├── DataSourcePage.tsx    # 数据源管理
│       │   ├── TableSelectorPage.tsx # 表选择 & AI 分析
│       │   └── TaskMonitorPage.tsx   # 任务监控
│       ├── api/                      # API 调用层
│       ├── types/                    # TypeScript 类型定义
│       └── components/               # 通用组件
└── docs/                             # 需求与设计文档
```

## 快速开始

### 前置依赖

- Java 17+
- Node.js 18+
- Maven 3.9+
- Apache Kafka (默认 `localhost:9092`)
- Apache Flink (默认 `localhost:8081`)
- Apache Doris (默认 `localhost:9030`)

### 后端启动

```bash
cd backend

# 编译
./mvnw clean package -DskipTests

# 启动 (默认端口 8080，使用 H2 文件数据库)
export DATASYNC_AI_API_KEY="your-openai-api-key"
java -jar target/datasync-0.0.1-SNAPSHOT.jar

# 或使用本地开发配置
java -jar target/datasync-0.0.1-SNAPSHOT.jar --spring.profiles.active=local
```

### 前端启动

```bash
cd frontend

# 安装依赖
npm install

# 启动开发服务器 (端口 3000，自动代理 /api 到后端 8080)
npm run dev
```

访问 `http://localhost:3000` 即可使用。

### 配置说明

后端配置位于 `backend/src/main/resources/application.yml`，关键配置项：

| 配置项 | 说明 | 默认值 |
|--------|------|--------|
| `datasync.kafka.bootstrap-servers` | Kafka 地址 | `localhost:9092` |
| `datasync.flink.api-url` | Flink REST API 地址 | `http://localhost:8081` |
| `datasync.doris.jdbc-url` | Doris FE JDBC 地址 | `jdbc:mysql://localhost:9030` |
| `datasync.doris.username` | Doris 用户名 | `root` |
| `datasync.ai.api-key` | AI API Key | 环境变量 `DATASYNC_AI_API_KEY` |
| `datasync.ai.model` | AI 模型 | `gpt-3.5-turbo` |
| `datasync.encryption.secret-key` | 密码加密密钥 | `datasync-secret-key-32bytes!!` |

## API 端点

### 数据源管理 `/api/datasources`

| 方法 | 路径 | 说明 |
|------|------|------|
| `POST` | `/` | 创建数据源 |
| `GET` | `/` | 获取数据源列表 |
| `GET` | `/{id}` | 获取数据源详情 |
| `PUT` | `/{id}` | 更新数据源 |
| `DELETE` | `/{id}` | 删除数据源 |
| `POST` | `/{id}/test` | 测试连接 |
| `GET` | `/{id}/tables` | 获取表列表 |
| `GET` | `/{id}/tables/schema` | 获取表结构详情 |

### AI 分析 `/api/ai`

| 方法 | 路径 | 说明 |
|------|------|------|
| `POST` | `/analyze` | 单表分析 |
| `POST` | `/batch-analyze` | 批量表分析 |

### 批量任务 `/api/batch-jobs`

| 方法 | 路径 | 说明 |
|------|------|------|
| `POST` | `/` | 创建并启动批量同步任务 |
| `GET` | `/` | 获取任务列表 |
| `GET` | `/{id}` | 获取任务详情 |

## 工作流程

1. **配置数据源** — 添加 MySQL / PostgreSQL / Oracle 连接信息，测试连通性
2. **选择表** — 浏览数据源中的表，勾选需要同步的表
3. **AI 分析** — 对选中的表执行批量 AI 分析，获取 Kafka、Doris、Routine Load 的最优配置建议
4. **提交任务** — 确认配置后一键提交，后台异步执行整个流水线
5. **监控进度** — 在任务监控页面实时查看同步进度和状态

## License

MIT

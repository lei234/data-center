# Data Integration Management Platform (数据集成管理平台)

## Overview

A web-based management platform that automates the OLTP-to-Apache-Doris data synchronization pipeline via Flink CDC -> Kafka -> Doris. Users connect OLTP data sources (MySQL, PostgreSQL, Oracle), browse and select tables, invoke AI analysis for partitioning/bucketing/model recommendations, and create batch synchronization tasks that provision the entire data pipeline (Kafka topics, Flink CDC jobs, Doris DDL, and Routine Load) with a single click.

## Tech Stack

| Layer | Technology | Purpose |
|-------|-----------|---------|
| Frontend | React 18 + TypeScript | SPA application |
| Frontend UI | Ant Design 5.x | Admin dashboard components |
| Frontend State | React Query (@tanstack/react-query 5.x) | Data fetching, caching, polling |
| Backend | Spring Boot 3.2 + Java 17 | REST API server |
| Backend ORM | Spring Data JPA + Hibernate | Database access |
| Meta Database | H2 (file/mem) / MySQL | Platform metadata storage |
| DB Connectivity | MySQL JDBC / PostgreSQL / Oracle JDBC | OLTP source connections |
| Kafka | kafka-clients 3.6.1 Admin API | Topic creation/management |
| Flink | Flink REST Client | CDC job submission/status |
| Doris | MySQL JDBC Driver | DDL execution, Routine Load |
| AI | OpenAI SDK | LLM-based analysis |
| Encryption | AES-256 (ECB/PKCS5Padding) | Credential storage |

## Architecture

```
                                                    LLM API
                                                      |
React SPA  --REST-->  Spring Boot Backend  --JDBC-->  OLTP Sources
  (Ant Design 5.x)      |     |     |     |           (MySQL/PG/Oracle)
                        |     |     |     |
                   Kafka   Flink  Doris  H2/MySQL
                   Admin   REST   JDBC   (metadata)
                   API     API
```

### Pipeline Flow

1. **Data Source Connection** -> JDBC connection to OLTP database
2. **Table Selection** -> Browse schema, select target tables
3. **AI Analysis** -> LLM generates Kafka/Doris/Routine Load recommendations
4. **Parameter Review** -> User confirms/adjusts AI suggestions
5. **Batch Submission** -> One-click pipeline creation for all tables:
   - Kafka Topic creation
   - Flink CDC SQL submission (OLTP -> Kafka)
   - Doris DDL execution (table creation)
   - Doris Routine Load creation (Kafka -> Doris)
6. **Monitoring** -> Task status tracking, error handling

## Directory Structure

```
/opt/data-center/
├── .planning/                   # GSD project framework
│   ├── PROJECT.md               # This file
│   ├── ROADMAP.md               # Phase roadmap
│   ├── intel/                    # Intelligence artifacts
│   └── codebase/                # Codebase mapping
├── docs/
│   └── superpowers/
│       ├── specs/
│       │   └── 2026-04-09-data-integration-platform-prd.md  # PRD
│       └── plans/
│           └── 2026-04-09-data-integration-platform.md      # Implementation plan
├── backend/
│   ├── pom.xml                  # Maven build file
│   ├── src/main/java/com/datasync/
│   │   ├── DataSyncApplication.java      # Entry point with @EnableAsync
│   │   ├── datasource/                   # Data source CRUD + schema discovery
│   │   ├── ai/                           # AI analysis service + prompt builder
│   │   ├── kafka/                        # Kafka Admin API client
│   │   ├── flink/                        # Flink REST API client
│   │   ├── doris/                        # Doris DDL + Routine Load client
│   │   ├── batch/                        # Batch orchestration entities + controller
│   │   └── infra/                        # Encryption, error handling
│   ├── src/main/resources/
│   │   ├── application.yml               # Main config
│   │   └── application-local.yml         # Local overrides
│   └── src/test/java/com/datasync/       # Unit tests
├── frontend/
│   ├── package.json
│   ├── vite.config.ts                    # Vite config with API proxy
│   ├── tsconfig.json
│   └── src/
│       ├── main.tsx                       # React entry, QueryClient setup
│       ├── App.tsx                        # Router + layout with Ant Design
│       ├── api/                           # REST API client functions
│       │   ├── client.ts                  # Axios instance
│       │   ├── datasources.ts
│       │   ├── ai.ts
│       │   └── batchJobs.ts
│       ├── types/index.ts                # Shared TypeScript interfaces
│       ├── pages/
│       │   ├── DataSourcePage.tsx         # Data source management
│       │   ├── TableSelectorPage.tsx      # Table browser + AI analysis
│       │   ├── TableDetailModal.tsx       # Table schema detail
│       │   └── TaskMonitorPage.tsx        # Task monitoring
│       └── components/
│           └── StatusTag.tsx             # Reusable status tag
└── CLAUDE.md                            # AI assistant guide
```

## How to Run

### Backend

```bash
cd backend
# Requires: Java 17, Maven 3.6+
mvn spring-boot:run
# Or: mvn package && java -jar target/data-integration-platform-*.jar
```

The backend starts on port 8080 with H2 file-based metadata storage. Configure external system endpoints in `application.yml`.

### Frontend

```bash
cd frontend
npm install
npm run dev
```

The frontend dev server starts on port 3000 with API proxy to `http://localhost:8080/api`.

## Key Configuration

See `backend/src/main/resources/application.yml`:

| Property | Description |
|----------|-------------|
| `datasync.kafka.bootstrap-servers` | Kafka broker address |
| `datasync.flink.rest-url` | Flink REST API base URL |
| `datasync.doris.jdbc-url` | Doris MySQL-compatible JDBC URL |
| `datasync.ai.api-key` | LLM API key |
| `datasync.ai.model` | LLM model name |
| `datasync.encryption.secret-key` | AES-256 key (must be 32 bytes) |

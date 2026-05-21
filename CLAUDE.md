# Data Integration Management Platform (数据集成管理平台)

## Project Overview

A web-based platform for automating OLTP -> Apache Doris data synchronization via a Flink CDC -> Kafka -> Doris pipeline. Users connect OLTP sources (MySQL, PostgreSQL, Oracle), browse and select tables, invoke AI analysis for pipeline parameter recommendations, and create batch synchronization tasks with a single click. Built with Spring Boot 3.2 + Java 17 backend and React 18 + TypeScript + Ant Design 5.x frontend.

## Tech Stack

- **Backend:** Java 17, Spring Boot 3.2, Spring Data JPA + Hibernate, H2/MySQL, kafka-clients 3.6.1, Flink REST API, MySQL JDBC (Doris), OpenAI SDK
- **Frontend:** React 18, TypeScript, Ant Design 5.x, React Query (@tanstack/react-query 5.x), Axios, Vite
- **Build:** Maven (backend), npm (frontend)

## Directory Structure

```
/opt/data-center/
├── .planning/              # GSD project framework
│   ├── PROJECT.md          # Project overview
│   ├── ROADMAP.md          # Phase roadmap
│   ├── intel/              # Intelligence artifacts
│   └── codebase/           # Codebase mapping
├── docs/superpowers/
│   ├── specs/              # PRD
│   └── plans/              # Implementation plan
├── backend/
│   ├── pom.xml
│   ├── src/main/java/com/datasync/
│   │   ├── DataSyncApplication.java
│   │   ├── datasource/     # Data source CRUD + schema discovery
│   │   ├── ai/             # AI analysis + prompt builder
│   │   ├── kafka/          # Kafka Admin API
│   │   ├── flink/          # Flink REST API
│   │   ├── doris/          # Doris DDL + Routine Load
│   │   ├── batch/          # Batch orchestration + entities
│   │   └── infra/          # Encryption, error handling
│   └── src/test/java/com/datasync/
├── frontend/
│   └── src/
│       ├── App.tsx          # Router + Ant Design layout
│       ├── main.tsx         # Entry point
│       ├── api/             # REST API client functions
│       ├── types/index.ts   # Shared TypeScript types
│       ├── pages/           # Page components
│       └── components/      # Shared components
└── CLAUDE.md                # This file
```

## How to Run

### Backend
```bash
cd backend
# Requires: Java 17, Maven 3.6+
mvn spring-boot:run
# Starts on port 8080 with H2 database
```

### Frontend
```bash
cd frontend
npm install
npm run dev
# Starts on port 3000, proxies /api to port 8080
```

## Coding Conventions

### Java Conventions
- **DTOs:** Java records (e.g., `CreateDataSourceRequest`, `TableInfo`, `TableAnalysisResult`)
- **Controllers:** Constructor injection, `@RestController` + `@RequestMapping("/api/...")`
- **Services:** `@Service`, constructor injection, `@Transactional` where appropriate
- **Entities:** JPA `@Entity` with `@Id @GeneratedValue`, no-arg constructors, traditional getters/setters (not using Lombok's @Data despite Lombok dependency)
- **Async orchestration:** `@Async` on `BatchJobOrchestrator`, `@EnableAsync` on application class
- **Encryption:** AES-256/ECB/PKCS5Padding via `CryptoUtil` component, key from config
- **Error handling:** `@RestControllerAdvice` with `GlobalExceptionHandler`, `ErrorResponse` record
- **Exception pattern:** `IllegalArgumentException` for bad requests, `RuntimeException` wrapped for system errors

### TypeScript/React Conventions
- **Components:** Functional components with TypeScript interfaces for props
- **Data fetching:** React Query (`useQuery`, `useMutation`) with `queryClient.invalidateQueries`
- **UI library:** Ant Design 5.x components (Card, Table, Modal, Form, Button, Tag, Space, Steps)
- **Pages:** Each major feature in a file under `pages/` (e.g., DataSourcePage.tsx, TableSelectorPage.tsx)
- **API modules:** Functions grouped by domain under `api/` (datasources.ts, ai.ts, batchJobs.ts)
- **Types:** Centralized in `types/index.ts`, interfaces match backend DTOs
- **Status display:** `StatusTag.tsx` component with color mapping (PENDING/RUNNING/SUCCESS/FAILED/STOPPED/RETRYING)
- **Proxying:** Vite dev server proxies `/api` to `http://localhost:8080`

## Key Architectural Patterns

### Pipeline (Orchestrator -> External Services)
The `BatchJobOrchestrator.executeBatch()` drives the complete pipeline per table:
1. `KafkaAdminService.createTopic()` -- Create Kafka topic
2. `FlinkTaskService.generateCdcSql()` + `submitSqlJob()` -- Submit CDC job
3. `DorisService.generateCreateTableDdl()` + `createTable()` -- Create table
4. `DorisService.createRoutineLoad()` -- Start loading

### AI Analysis Flow
`DataSourceService.getTableSchema()` -> `AiService.analyze()` -> returns `TableAnalysisResult` with Kafka, Doris, model, and Routine Load suggestions. Falls back to defaults on failure.

### Data Flow
```
OLTP DB --[JDBC]--> Backend --[Flink CDC]--> Kafka --[Routine Load]--> Doris
```

## Known Gaps

These are the pieces documented in the plan but not yet implemented:

1. **Missing frontend files:**
   - `frontend/src/pages/BatchJobPage.tsx` -- Parameter confirmation + batch submission + progress UI
   - `frontend/src/api/syncTasks.ts` -- Sync task API endpoints

2. **Missing backend APIs:**
   - `PUT /api/sync-tasks/:id/start` -- Start a sync task
   - `PUT /api/sync-tasks/:id/stop` -- Stop a sync task
   - `GET /api/sync-tasks/:id/logs` -- View task execution logs
   - Retry mechanism for failed tasks (BT-005)

3. **Missing frontend features:**
   - Edit datasource UI (PUT form in modal)
   - Test connection button in DataSourcePage list view
   - Log viewing UI
   - Retry button for failed tasks
   - Routine Load status display

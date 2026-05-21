# Roadmap

## Phase 1: Infrastructure + Data Source Management

**Status: COMPLETE** -- All backend services, frontend pages, and tests are built.

**Requirements:**
- DS-001: Add data source -- DONE (DataSourceService.create, DataSourcePage form)
- DS-002: Test connection -- DONE (DataSourceService.testConnection, POST /api/datasources/{id}/test)
- DS-003: Edit data source -- DONE (DataSourceService.update, PUT /api/datasources/{id})
- DS-004: Delete data source -- DONE (DataSourceService.delete, DELETE /api/datasources/{id})
- DS-005: List data sources -- DONE (DataSourceService.listAll, GET /api/datasources)
- DS-006: Pull table list -- DONE (DataSourceService.listTables, GET /api/datasources/{id}/tables)
- DS-007: Pull table schema -- DONE (DataSourceService.getTableSchema, GET /api/datasources/{id}/tables/schema)

**Backend artifacts:**
- Project scaffold (pom.xml, application configs, DataSyncApplication.java)
- Infra layer (CryptoUtil AES encryption, GlobalExceptionHandler, ErrorResponse)
- DataSource entity + JPA repository
- DTOs (CreateDataSourceRequest, TableInfo, ColumnInfo)
- DataSourceService (CRUD, connection test, schema discovery)
- DataSourceController (REST API)
- Unit tests (CryptoUtilTest, DataSourceServiceTest)

**Frontend artifacts:**
- Frontend scaffold (package.json, vite.config.ts, tsconfig.json, index.html)
- API client infrastructure (Axios instance, datasources.ts API)
- Types (index.ts)
- DataSourcePage.tsx (CRUD table, add modal, delete confirmation)
- App.tsx (router + layout with Ant Design)
- main.tsx (React entry with QueryClient + locale)

---

## Phase 2: AI Analysis + Table Selector

**Status: COMPLETE** -- AI service, table browser, and analysis UI are built.

**Requirements:**
- TS-001: Table list display with schema grouping -- DONE (TableSelectorPage)
- TS-002: Multi-select tables (select all, deselect, search filter) -- DONE (Table rowSelection)
- TS-003: Batch AI analysis -- DONE (aiApi.batchAnalyze, batch AI mutation)
- TS-004: View table structure details -- DONE (TableDetailModal)
- AI-001: Kafka parameter suggestions -- DONE (AiService.analyze -> KafkaSuggestion)
- AI-002: Doris partitioning/bucketing suggestions -- DONE (AiService -> DorisSuggestion)
- AI-003: Model suggestions (fact/dimension/snowflake) -- DONE (AiService -> ModelSuggestion)
- AI-004: Analysis dimension recommendations -- DONE (analysisDimensions in result)
- AI-005: Routine Load parameter suggestions -- DONE (AiService -> RoutineLoadSuggestion)
- AI-006: Batch analysis -- DONE (AiService.batchAnalyze, POST /api/ai/batch-analyze)

**Backend artifacts:**
- TableAnalyzeRequest, TableAnalysisResult DTOs
- AnalysisPromptBuilder (LLM prompt construction)
- AiService (OpenAI SDK integration, response parsing, default fallback)
- AiController (REST endpoints: analyze, batch-analyze)
- Unit test (AiServiceTest)

**Frontend artifacts:**
- TableSelectorPage.tsx (steps UI, source selection, table browser, AI analysis trigger, results accordion)
- TableDetailModal.tsx (column schema modal)
- ai.ts API client

---

## Phase 3: Batch Task Creation

**Status: SUBSTANTIALLY COMPLETE** -- Backend orchestrator and all external service integrations are built. Frontend missing: BatchJobPage.tsx, syncTasks.ts API.

**Requirements:**
- BT-001: Parameter confirmation page -- DONE (TableSyncConfig DTO, batch creation request format)
- BT-002: Batch submission -- DONE (BatchJobController.create, BatchJobOrchestrator.executeBatch)
- BT-003: Progress display -- DONE (BatchJob entity tracks completed/failed counts, BatchJobResponse)
- BT-004: Error handling (single table failure doesn't block others) -- DONE (Orchestrator per-task try/catch)
- BT-005: Retry mechanism -- NOT DONE (no retry endpoint or logic yet)

**Pipeline steps (per table in orchestrator):**
1. Create Kafka Topic -- DONE (KafkaAdminService.createTopic)
2. Generate Flink CDC SQL -> Submit Flink job -- DONE (FlinkTaskService.generateCdcSql, submitSqlJob)
3. Execute Doris DDL to create table -- DONE (DorisService.createTable, generateCreateTableDdl)
4. Create Doris Routine Load (Kafka -> Doris) -- DONE (DorisService.createRoutineLoad)
5. Record SyncTask status -- DONE (SyncTaskStatus tracking in orchestrator)

**Backend artifacts:**
- Batch entities: BatchJob, SyncTask, TaskLog, SyncTaskStatus enum + JPA repositories
- Batch DTOs: CreateBatchJobRequest, BatchJobResponse, TableSyncConfig
- KafkaAdminService (createTopic, topicExists, deleteTopic)
- FlinkTaskService (submitSqlJob, getJobStatus, stopJob, generateCdcSql)
- DorisService (generateCreateTableDdl, createTable, createRoutineLoad, getRoutineLoadStatus)
- BatchJobOrchestrator (@Async orchestration, per-task pipeline execution)
- BatchJobController (CRUD endpoints for batch jobs)
- DataSyncApplication has @EnableAsync

**Frontend artifacts:**
- batchJobs.ts API client -- DONE
- BatchJobPage.tsx -- MISSING (not created)

**Missing:**
- `frontend/src/pages/BatchJobPage.tsx` -- Parameter confirmation + batch creation + progress page
- `frontend/src/api/syncTasks.ts` -- Sync task API endpoints
- Retry mechanism (BT-005)

---

## Phase 4: Task Monitoring + Polish

**Status: PARTIALLY COMPLETE** -- TaskMonitorPage exists with auto-refresh. Several gaps remain.

**Requirements:**
- TM-001: Task list with filtering -- DONE (TaskMonitorPage with batch job list table)
- TM-002: Task details (Flink Job ID, Kafka Topic, Doris table, status) -- DONE (expanded row render)
- TM-003: Start/stop tasks -- NOT DONE (no start/stop APIs or UI buttons)
- TM-004: View logs -- NOT DONE (no log viewing API or UI)
- TM-005: Batch task details -- DONE (expanded sub-table with per-task status)
- TM-006: Routine Load status display -- NOT DONE (no frontend display for Routine Load status)

**Backend artifacts:**
- TaskLog entity + repository -- DONE
- BatchJobController list/detail endpoints -- DONE

**Frontend artifacts:**
- TaskMonitorPage.tsx with auto-refresh (5s) -- DONE
- StatusTag.tsx reusable component -- DONE

**Missing:**
- PUT `/api/sync-tasks/:id/start` -- Start task API
- PUT `/api/sync-tasks/:id/stop` -- Stop task API
- GET `/api/sync-tasks/:id/logs` -- Task log API
- Log viewing UI
- Retry button for failed tasks
- Edit datasource UI (PUT form on DataSourcePage)
- Test connection button on DataSourcePage list view

---

## Phase Dependencies

```
Phase 1 (Infrastructure + DataSource)
  |
  v
Phase 2 (AI Analysis + Table Selector)
  |
  v
Phase 3 (Batch Task Creation)
  |
  v
Phase 4 (Task Monitoring + Polish)
```

- Phase 2 depends on Phase 1 for data source connectivity (table schema fetching)
- Phase 3 depends on Phase 2 for AI analysis results (parameter configurations)
- Phase 4 depends on Phase 3 for task data to monitor

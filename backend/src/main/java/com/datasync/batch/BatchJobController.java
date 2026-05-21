package com.datasync.batch;

import com.datasync.batch.dto.BatchJobResponse;
import com.datasync.batch.dto.CreateBatchJobRequest;
import com.datasync.batch.dto.RoutineLoadStatusResponse;
import com.datasync.batch.dto.TableSyncConfig;
import com.datasync.doris.DorisService;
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
    private final DorisService dorisService;

    public BatchJobController(BatchJobRepository batchJobRepository,
                              SyncTaskRepository syncTaskRepository,
                              TaskLogRepository taskLogRepository,
                              BatchJobOrchestrator orchestrator,
                              DorisService dorisService) {
        this.batchJobRepository = batchJobRepository;
        this.syncTaskRepository = syncTaskRepository;
        this.taskLogRepository = taskLogRepository;
        this.orchestrator = orchestrator;
        this.dorisService = dorisService;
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

    @GetMapping("/{id}/routine-load-status")
    public List<RoutineLoadStatusResponse> getRoutineLoadStatus(@PathVariable Long id) {
        BatchJob job = batchJobRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("BatchJob not found: " + id));
        return job.getTasks().stream()
                .filter(t -> t.getRoutineLoadName() != null && t.getDorisDatabase() != null)
                .map(t -> {
                    String status = dorisService.getRoutineLoadStatus(t.getDorisDatabase(), t.getRoutineLoadName());
                    return new RoutineLoadStatusResponse(t.getId(), t.getTableName(), t.getRoutineLoadName(), status);
                })
                .toList();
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

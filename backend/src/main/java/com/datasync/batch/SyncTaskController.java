package com.datasync.batch;

import com.datasync.flink.FlinkTaskService;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/sync-tasks")
public class SyncTaskController {

    private final SyncTaskRepository syncTaskRepository;
    private final TaskLogRepository taskLogRepository;
    private final BatchJobOrchestrator orchestrator;
    private final FlinkTaskService flinkTaskService;

    public SyncTaskController(SyncTaskRepository syncTaskRepository,
                              TaskLogRepository taskLogRepository,
                              BatchJobOrchestrator orchestrator,
                              FlinkTaskService flinkTaskService) {
        this.syncTaskRepository = syncTaskRepository;
        this.taskLogRepository = taskLogRepository;
        this.orchestrator = orchestrator;
        this.flinkTaskService = flinkTaskService;
    }

    @GetMapping
    public List<SyncTaskResponse> list(@RequestParam(required = false) Long batchJobId) {
        List<SyncTask> tasks;
        if (batchJobId != null) {
            tasks = syncTaskRepository.findByBatchJobId(batchJobId);
        } else {
            tasks = syncTaskRepository.findAll();
        }
        return tasks.stream().map(this::toResponse).toList();
    }

    @GetMapping("/{id}")
    public SyncTaskResponse getById(@PathVariable Long id) {
        SyncTask task = syncTaskRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("SyncTask not found: " + id));
        return toResponse(task);
    }

    @PutMapping("/{id}/start")
    public SyncTaskResponse start(@PathVariable Long id) {
        SyncTask task = syncTaskRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("SyncTask not found: " + id));

        if (task.getStatus() != SyncTaskStatus.STOPPED) {
            throw new IllegalArgumentException("Task is not in STOPPED state: " + task.getStatus());
        }

        orchestrator.retryTask(id);
        task = syncTaskRepository.findById(id).orElseThrow();
        return toResponse(task);
    }

    @PutMapping("/{id}/stop")
    public SyncTaskResponse stop(@PathVariable Long id) {
        SyncTask task = syncTaskRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("SyncTask not found: " + id));

        if (task.getFlinkJobId() != null) {
            flinkTaskService.stopJob(task.getFlinkJobId());
        }

        task.setStatus(SyncTaskStatus.STOPPED);
        syncTaskRepository.save(task);

        return toResponse(task);
    }

    @GetMapping("/{id}/logs")
    public List<TaskLogEntry> getLogs(@PathVariable Long id) {
        SyncTask task = syncTaskRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("SyncTask not found: " + id));

        return taskLogRepository.findByTaskIdOrderByTimestampDesc(id).stream()
                .map(log -> new TaskLogEntry(
                        log.getTimestamp().toString(),
                        log.getLevel(),
                        log.getMessage()))
                .toList();
    }

    @PostMapping("/{id}/retry")
    public SyncTaskResponse retry(@PathVariable Long id) {
        SyncTask task = syncTaskRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("SyncTask not found: " + id));

        if (task.getStatus() != SyncTaskStatus.FAILED) {
            throw new IllegalArgumentException("Task is not in FAILED state: " + task.getStatus());
        }

        orchestrator.retryTask(id);
        task = syncTaskRepository.findById(id).orElseThrow();
        return toResponse(task);
    }

    @ExceptionHandler(IllegalArgumentException.class)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    public String handleIllegalArgument(IllegalArgumentException e) {
        return e.getMessage();
    }

    private SyncTaskResponse toResponse(SyncTask task) {
        return new SyncTaskResponse(
                task.getId(),
                task.getBatchJob().getId(),
                task.getSchemaName(),
                task.getTableName(),
                task.getKafkaTopic(),
                task.getDorisDatabase(),
                task.getDorisTable(),
                task.getFlinkJobId(),
                task.getRoutineLoadName(),
                task.getStatus(),
                task.getErrorMessage(),
                task.getCreatedAt()
        );
    }

    public record SyncTaskResponse(
            Long id,
            Long batchJobId,
            String schemaName,
            String tableName,
            String kafkaTopic,
            String dorisDatabase,
            String dorisTable,
            String flinkJobId,
            String routineLoadName,
            SyncTaskStatus status,
            String errorMessage,
            java.time.Instant createdAt
    ) {}

    public record TaskLogEntry(
            String timestamp,
            String level,
            String message
    ) {}
}

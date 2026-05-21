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

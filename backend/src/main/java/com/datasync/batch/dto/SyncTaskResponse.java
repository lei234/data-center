package com.datasync.batch.dto;

import com.datasync.batch.SyncTaskStatus;

import java.time.Instant;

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
    Instant createdAt
) {}

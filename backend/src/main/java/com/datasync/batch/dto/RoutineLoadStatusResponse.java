package com.datasync.batch.dto;

public record RoutineLoadStatusResponse(
    Long taskId,
    String tableName,
    String routineLoadName,
    String status
) {}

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

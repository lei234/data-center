package com.datasync.datasource.dto;

public record TableInfo(
    String schemaName,
    String tableName,
    String tableComment,
    int columnCount,
    long estimatedRows
) {}

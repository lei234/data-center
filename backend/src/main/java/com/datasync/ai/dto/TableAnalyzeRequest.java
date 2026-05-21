package com.datasync.ai.dto;

import com.datasync.datasource.dto.ColumnInfo;

public record TableAnalyzeRequest(
    String schemaName,
    String tableName,
    ColumnInfo schema,
    String dataSourceType
) {}

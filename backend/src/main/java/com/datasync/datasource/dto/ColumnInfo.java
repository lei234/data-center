package com.datasync.datasource.dto;

import java.util.List;

public record ColumnInfo(
    String schemaName,
    String tableName,
    List<ColumnDetail> columns,
    List<String> primaryKeyColumns,
    List<IndexInfo> indexes,
    long estimatedRows
) {
    public record ColumnDetail(
        String name,
        String typeName,
        int jdbcType,
        boolean nullable,
        String comment
    ) {}

    public record IndexInfo(
        String name,
        List<String> columns,
        boolean unique
    ) {}
}

package com.datasync.ai.prompt;

import com.datasync.datasource.dto.ColumnInfo;
import org.springframework.stereotype.Component;

@Component
public class AnalysisPromptBuilder {

    public String buildPrompt(TableSchemaInput input) {
        return """
                你是一个数据仓库架构师。请分析以下表结构，给出数据集成到 Doris 的建议。

                表名: %s.%s
                数据源类型: %s
                预估行数: %d

                列信息:
                %s

                主键: %s
                索引: %s

                请以 JSON 格式返回，格式如下：
                {
                  "kafka": {
                    "partitions": <int, based on data volume>,
                    "replicas": <int, usually 1 or 2>,
                    "reason": "<reason>"
                  },
                  "doris": {
                    "partitionKey": "<partition key suggestion>",
                    "buckets": <int, bucket count>,
                    "reason": "<reason>"
                  },
                  "model": {
                    "type": "<fact|dimension|snowflake>",
                    "reason": "<reason>"
                  },
                  "routineLoad": {
                    "desiredConcurrentNumber": <int>,
                    "maxBatchIntervalSeconds": <int>,
                    "reason": "<reason>"
                  },
                  "analysisDimensions": ["<dimension1>", "<dimension2>"]
                }
                """.formatted(
                input.schemaName(),
                input.tableName(),
                input.dataSourceType(),
                input.estimatedRows(),
                formatColumns(input.columns()),
                String.join(", ", input.primaryKeys()),
                formatIndexes(input.indexes())
        );
    }

    private String formatColumns(java.util.List<ColumnInfo.ColumnDetail> columns) {
        StringBuilder sb = new StringBuilder();
        for (ColumnInfo.ColumnDetail c : columns) {
            sb.append("  - %s %s (nullable: %s, comment: %s)\n".formatted(
                    c.name(), c.typeName(), c.nullable(), c.comment()));
        }
        return sb.toString();
    }

    private String formatIndexes(java.util.List<ColumnInfo.IndexInfo> indexes) {
        StringBuilder sb = new StringBuilder();
        for (ColumnInfo.IndexInfo i : indexes) {
            sb.append("  - %s on %s (unique: %s)\n".formatted(
                    i.name(), String.join(", ", i.columns()), i.unique()));
        }
        return sb.toString();
    }

    public record TableSchemaInput(
        String schemaName,
        String tableName,
        java.util.List<ColumnInfo.ColumnDetail> columns,
        java.util.List<String> primaryKeys,
        java.util.List<ColumnInfo.IndexInfo> indexes,
        long estimatedRows,
        String dataSourceType
    ) {}
}

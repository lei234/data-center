package com.datasync.ai.dto;

import java.util.List;

public record TableAnalysisResult(
    String tableName,
    KafkaSuggestion kafka,
    DorisSuggestion doris,
    ModelSuggestion model,
    RoutineLoadSuggestion routineLoad,
    List<String> analysisDimensions,
    String rawResponse
) {
    public record KafkaSuggestion(int partitions, int replicas, String reason) {}
    public record DorisSuggestion(String partitionKey, int buckets, String reason) {}
    public record ModelSuggestion(String type, String reason) {}
    public record RoutineLoadSuggestion(int desiredConcurrentNumber, int maxBatchIntervalSeconds, String reason) {}
}

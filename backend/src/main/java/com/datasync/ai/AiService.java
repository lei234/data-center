package com.datasync.ai;

import com.datasync.ai.dto.TableAnalyzeRequest;
import com.datasync.ai.dto.TableAnalysisResult;
import com.datasync.ai.prompt.AnalysisPromptBuilder;
import com.datasync.ai.prompt.AnalysisPromptBuilder.TableSchemaInput;
import com.datasync.datasource.dto.ColumnInfo;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.theokanning.openai.service.OpenAiService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

@Service
public class AiService {

    private static final Logger log = LoggerFactory.getLogger(AiService.class);

    private final AnalysisPromptBuilder promptBuilder;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${datasync.ai.api-key}")
    private String apiKey;

    @Value("${datasync.ai.model}")
    private String model;

    @Value("${datasync.ai.timeout-seconds}")
    private int timeoutSeconds;

    public AiService(AnalysisPromptBuilder promptBuilder) {
        this.promptBuilder = promptBuilder;
    }

    public TableAnalysisResult analyze(TableAnalyzeRequest request) {
        ColumnInfo schema = request.schema();
        var input = new TableSchemaInput(
                request.schemaName(), request.tableName(),
                schema.columns(), schema.primaryKeyColumns(),
                schema.indexes(), schema.estimatedRows(),
                request.dataSourceType()
        );

        String prompt = promptBuilder.buildPrompt(input);

        try {
            String response = callOpenAI(prompt);
            return parseResponse(request.tableName(), response);
        } catch (Exception e) {
            log.warn("AI analysis failed for table {}, returning defaults", request.tableName());
            return getDefaultResult(request.tableName());
        }
    }

    public List<TableAnalysisResult> batchAnalyze(List<TableAnalyzeRequest> requests) {
        List<TableAnalysisResult> results = new ArrayList<>();
        for (TableAnalyzeRequest req : requests) {
            results.add(analyze(req));
        }
        return results;
    }

    private String callOpenAI(String prompt) {
        OpenAiService service = new OpenAiService(apiKey, Duration.ofSeconds(timeoutSeconds));
        com.theokanning.openai.completion.chat.ChatMessage msg =
            new com.theokanning.openai.completion.chat.ChatMessage("user", prompt);
        var req = com.theokanning.openai.completion.chat.ChatCompletionRequest.builder()
                .model(model)
                .messages(List.of(msg))
                .temperature(0.3)
                .maxTokens(2000)
                .build();
        var result = service.createChatCompletion(req);
        return result.getChoices().get(0).getMessage().getContent().trim();
    }

    private TableAnalysisResult parseResponse(String tableName, String response) throws Exception {
        String json = response;
        if (response.contains("```json")) {
            json = response.substring(response.indexOf("```json") + 7, response.lastIndexOf("```"));
        } else if (response.contains("```")) {
            json = response.substring(response.indexOf("```") + 3, response.lastIndexOf("```"));
        }

        JsonNode root = objectMapper.readTree(json);
        JsonNode kafka = root.get("kafka");
        JsonNode doris = root.get("doris");
        JsonNode mdl = root.get("model");
        JsonNode rl = root.get("routineLoad");

        return new TableAnalysisResult(
            tableName,
            new TableAnalysisResult.KafkaSuggestion(
                kafka.get("partitions").asInt(),
                kafka.get("replicas").asInt(),
                kafka.get("reason").asText()),
            new TableAnalysisResult.DorisSuggestion(
                doris.get("partitionKey").asText(),
                doris.get("buckets").asInt(),
                doris.get("reason").asText()),
            new TableAnalysisResult.ModelSuggestion(
                mdl.get("type").asText(),
                mdl.get("reason").asText()),
            new TableAnalysisResult.RoutineLoadSuggestion(
                rl.get("desiredConcurrentNumber").asInt(),
                rl.get("maxBatchIntervalSeconds").asInt(),
                rl.get("reason").asText()),
            extractDimensions(root),
            response
        );
    }

    private List<String> extractDimensions(JsonNode root) {
        List<String> dims = new ArrayList<>();
        JsonNode arr = root.get("analysisDimensions");
        if (arr != null && arr.isArray()) {
            for (JsonNode n : arr) dims.add(n.asText());
        }
        return dims;
    }

    private TableAnalysisResult getDefaultResult(String tableName) {
        return new TableAnalysisResult(
            tableName,
            new TableAnalysisResult.KafkaSuggestion(3, 1, "AI analysis failed, using defaults"),
            new TableAnalysisResult.DorisSuggestion("date", 10, "AI analysis failed, using defaults"),
            new TableAnalysisResult.ModelSuggestion("fact", "AI analysis failed, defaulting to fact table"),
            new TableAnalysisResult.RoutineLoadSuggestion(3, 60, "AI analysis failed, using defaults"),
            List.of(),
            "AI analysis failed, using defaults"
        );
    }
}

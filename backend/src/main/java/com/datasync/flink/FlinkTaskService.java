package com.datasync.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.*;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import com.datasync.datasource.dto.ColumnInfo.ColumnDetail;

import java.sql.Types;
import java.util.List;
import java.util.Map;

@Service
public class FlinkTaskService {

    private static final Logger log = LoggerFactory.getLogger(FlinkTaskService.class);

    private final RestTemplate restTemplate = new RestTemplate();
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${datasync.flink.rest-url}")
    private String flinkRestUrl;

    public String submitSqlJob(String jobName, String sql) {
        try {
            String url = flinkRestUrl + "/v1/sql-statements";
            String payload = objectMapper.writeValueAsString(Map.of(
                    "statement", sql,
                    "name", jobName
            ));

            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);
            HttpEntity<String> entity = new HttpEntity<>(payload, headers);

            ResponseEntity<String> response = restTemplate.exchange(url, HttpMethod.POST, entity, String.class);
            JsonNode result = objectMapper.readTree(response.getBody());
            String jobId = result.get("operationHandle").asText();
            log.info("Submitted Flink job: {} -> {}", jobName, jobId);
            return jobId;
        } catch (Exception e) {
            log.error("Failed to submit Flink job: {}", jobName, e);
            throw new RuntimeException("Failed to submit Flink job", e);
        }
    }

    public String getJobStatus(String jobId) {
        try {
            String url = flinkRestUrl + "/jobs/" + jobId;
            ResponseEntity<String> response = restTemplate.getForEntity(url, String.class);
            JsonNode result = objectMapper.readTree(response.getBody());
            return result.get("state").asText("UNKNOWN");
        } catch (Exception e) {
            log.warn("Failed to get Flink job status: {}", jobId);
            return "UNKNOWN";
        }
    }

    public void stopJob(String jobId) {
        try {
            String url = flinkRestUrl + "/jobs/" + jobId + "?mode=cancel";
            restTemplate.patchForObject(url, null, Void.class);
            log.info("Stopped Flink job: {}", jobId);
        } catch (Exception e) {
            log.error("Failed to stop Flink job: {}", jobId, e);
            throw new RuntimeException("Failed to stop Flink job", e);
        }
    }

    public String generateCdcSql(String sourceType, String jdbcUrl, String username, String password,
                                  String schemaName, String tableName, String kafkaTopic, String kafkaBootstrap,
                                  List<ColumnDetail> columns, List<String> primaryKeys) {
        String sourceConnector = switch (sourceType.toLowerCase()) {
            case "mysql" -> "mysql-cdc";
            case "postgresql" -> "postgres-cdc";
            case "oracle" -> "oracle-cdc";
            default -> throw new IllegalArgumentException("Unsupported source type: " + sourceType);
        };

        String encodedPassword = password.replace("'", "\\'");
        String sourceColumns = buildColumnsBlock(columns, primaryKeys);
        String sinkColumns = buildColumnsBlock(columns, null);

        return """
                CREATE TABLE flink_cdc_source_%s (
                %s
                ) WITH (
                    'connector' = '%s',
                    'hostname' = '%s',
                    'port' = '%s',
                    'username' = '%s',
                    'password' = '%s',
                    'database-name' = '%s',
                    'schema-name' = '%s',
                    'table-name' = '%s'
                );

                CREATE TABLE kafka_sink_%s (
                %s
                ) WITH (
                    'connector' = 'kafka',
                    'topic' = '%s',
                    'properties.bootstrap.servers' = '%s',
                    'format' = 'json'
                );

                INSERT INTO kafka_sink_%s SELECT * FROM flink_cdc_source_%s;
                """.formatted(
                tableName, sourceColumns, sourceConnector,
                extractHost(jdbcUrl), extractPort(jdbcUrl),
                username, encodedPassword,
                extractDatabase(jdbcUrl), schemaName, tableName,
                tableName, sinkColumns,
                kafkaTopic, kafkaBootstrap,
                tableName, tableName
        );
    }

    private String buildColumnsBlock(List<ColumnDetail> columns, List<String> primaryKeys) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < columns.size(); i++) {
            ColumnDetail col = columns.get(i);
            String flinkType = jdbcTypeToFlinkType(col.jdbcType());
            sb.append("    `").append(col.name()).append("` ").append(flinkType).append(",\n");
        }
        if (primaryKeys != null && !primaryKeys.isEmpty()) {
            sb.append("    PRIMARY KEY (");
            for (int i = 0; i < primaryKeys.size(); i++) {
                sb.append("`").append(primaryKeys.get(i)).append("`");
                if (i < primaryKeys.size() - 1) {
                    sb.append(", ");
                }
            }
            sb.append(") NOT ENFORCED\n");
        } else if (sb.length() >= 2) {
            // No PK clause — remove trailing comma from last column
            sb.setLength(sb.length() - 2);
            sb.append("\n");
        }
        return sb.toString();
    }

    private static String jdbcTypeToFlinkType(int jdbcType) {
        return switch (jdbcType) {
            case Types.INTEGER, Types.BIGINT, Types.SMALLINT, Types.TINYINT -> "INT";
            case Types.VARCHAR, Types.CHAR, Types.LONGVARCHAR, Types.NVARCHAR -> "STRING";
            case Types.DECIMAL, Types.NUMERIC -> "DECIMAL(38, 18)";
            case Types.DATE -> "DATE";
            case Types.TIMESTAMP, Types.TIMESTAMP_WITH_TIMEZONE -> "TIMESTAMP(3)";
            case Types.TIME -> "TIME";
            case Types.BOOLEAN, Types.BIT -> "BOOLEAN";
            case Types.DOUBLE, Types.FLOAT -> "DOUBLE";
            case Types.REAL -> "FLOAT";
            default -> "STRING";
        };
    }

    private String extractHost(String jdbcUrl) {
        try {
            String urlPart = jdbcUrl.split("//")[1];
            return urlPart.split(":")[0];
        } catch (Exception e) {
            return "localhost";
        }
    }

    private String extractPort(String jdbcUrl) {
        try {
            String urlPart = jdbcUrl.split("//")[1];
            String port = urlPart.split(":")[1].split("/")[0];
            return port;
        } catch (Exception e) {
            return "3306";
        }
    }

    private String extractDatabase(String jdbcUrl) {
        try {
            String urlPart = jdbcUrl.split("//")[1];
            return urlPart.split("/")[1].split("\\?")[0];
        } catch (Exception e) {
            return "test";
        }
    }
}

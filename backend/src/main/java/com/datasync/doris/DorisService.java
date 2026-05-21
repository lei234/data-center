package com.datasync.doris;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.stereotype.Service;

import com.datasync.datasource.dto.ColumnInfo;

import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Pattern;

@Service
public class DorisService {

    private static final Logger log = LoggerFactory.getLogger(DorisService.class);
    private static final Pattern IDENTIFIER_PATTERN = Pattern.compile("^[a-zA-Z_][a-zA-Z0-9_]*$");

    static String validateIdentifier(String name, String context) {
        if (name == null || !IDENTIFIER_PATTERN.matcher(name).matches()) {
            throw new IllegalArgumentException(
                "Invalid identifier for " + context + ": " + name);
        }
        return name;
    }

    @Value("${datasync.doris.jdbc-url}")
    private String jdbcUrl;

    @Value("${datasync.doris.username}")
    private String username;

    @Value("${datasync.doris.password}")
    private String password;

    private javax.sql.DataSource getDataSource() {
        DriverManagerDataSource ds = new DriverManagerDataSource();
        ds.setDriverClassName("com.mysql.cj.jdbc.Driver");
        ds.setUrl(jdbcUrl);
        ds.setUsername(username);
        ds.setPassword(password);
        return ds;
    }

    public void createTable(String database, String tableName, String ddl) {
        String safeDb = validateIdentifier(database, "database");
        String safeTable = validateIdentifier(tableName, "table");
        JdbcTemplate jdbc = new JdbcTemplate(getDataSource());
        try {
            jdbc.execute("CREATE DATABASE IF NOT EXISTS `" + safeDb + "`");
            jdbc.execute("USE `" + safeDb + "`");
            jdbc.execute(ddl);
            log.info("Created Doris table: {}.{}", safeDb, safeTable);
        } catch (Exception e) {
            throw new RuntimeException("Failed to create Doris table", e);
        }
    }

    public String generateCreateTableDdl(String database, String tableName,
                                          String partitionKey, int buckets,
                                          Map<String, String> columns) {
        validateIdentifier(database, "database");
        validateIdentifier(tableName, "table");
        validateIdentifier(partitionKey, "partition key");
        if (!columns.containsKey(partitionKey)) {
            throw new IllegalArgumentException(
                "Partition key not found in columns: " + partitionKey);
        }
        for (String col : columns.keySet()) {
            validateIdentifier(col, "column");
        }
        StringBuilder sb = new StringBuilder();
        sb.append("CREATE TABLE `").append(database).append("`.`").append(tableName).append("` (\n");
        for (var entry : columns.entrySet()) {
            sb.append("    `").append(entry.getKey()).append("` ").append(entry.getValue()).append(",\n");
        }
        sb.append(") ENGINE=OLAP\n");
        sb.append("DUPLICATE KEY(").append(columns.keySet().iterator().next()).append(")\n");
        sb.append("PARTITION BY RANGE(`").append(partitionKey).append("`) ()\n");
        sb.append("DISTRIBUTED BY HASH(").append(columns.keySet().iterator().next()).append(") BUCKETS ").append(buckets).append("\n");
        sb.append("PROPERTIES (\n");
        sb.append("    'replication_allocation' = 'tag.location.default: 1'\n");
        sb.append(");\n");
        return sb.toString();
    }

    public static Map<String, String> buildColumnMap(ColumnInfo columnInfo) {
        Map<String, String> map = new LinkedHashMap<>();
        // Put primary key columns first for DUPLICATE KEY / DISTRIBUTED BY HASH
        for (String pk : columnInfo.primaryKeyColumns()) {
            validateIdentifier(pk, "primary key column");
            for (var col : columnInfo.columns()) {
                if (col.name().equals(pk)) {
                    map.put(col.name(), jdbcTypeToDorisType(col.jdbcType(), col.typeName()));
                    break;
                }
            }
        }
        // Then put remaining columns
        for (var col : columnInfo.columns()) {
            if (!map.containsKey(col.name())) {
                validateIdentifier(col.name(), "column");
                map.put(col.name(), jdbcTypeToDorisType(col.jdbcType(), col.typeName()));
            }
        }
        return map;
    }

    private static String jdbcTypeToDorisType(int jdbcType, String typeName) {
        return switch (jdbcType) {
            case Types.TINYINT, Types.SMALLINT, Types.INTEGER -> "INT";
            case Types.BIGINT -> "BIGINT";
            case Types.FLOAT, Types.REAL -> "FLOAT";
            case Types.DOUBLE -> "DOUBLE";
            case Types.DECIMAL, Types.NUMERIC -> "DECIMAL(38,18)";
            case Types.VARCHAR, Types.CHAR, Types.LONGVARCHAR, Types.NVARCHAR, Types.LONGNVARCHAR -> {
                String upper = typeName.toUpperCase();
                if (upper.contains("VARCHAR")) yield "VARCHAR(255)";
                if (upper.contains("CHAR")) yield "CHAR(100)";
                if (upper.contains("TEXT") || upper.contains("CLOB")) yield "TEXT";
                yield "STRING";
            }
            case Types.DATE -> "DATE";
            case Types.TIMESTAMP, Types.TIMESTAMP_WITH_TIMEZONE -> "DATETIME";
            case Types.BOOLEAN, Types.BIT -> "BOOLEAN";
            default -> "STRING";
        };
    }

    public void createRoutineLoad(String database, String loadName, String kafkaTopic,
                                   String kafkaBootstrap, int concurrent, int maxIntervalSeconds) {
        String safeDb = validateIdentifier(database, "database");
        String safeLoad = validateIdentifier(loadName, "routine load");
        String safeTopic = validateIdentifier(kafkaTopic, "kafka topic");
        String sql = """
                CREATE ROUTINE LOAD `%s`.`%s` ON `%s`
                COLUMNS(*)
                FROM KAFKA (
                    "kafka_broker_list" = "%s",
                    "kafka_topic" = "%s",
                    "desired_concurrent_number" = "%d",
                    "max_batch_interval" = "%d",
                    "format" = "json"
                );
                """.formatted(safeDb, safeLoad, safeLoad.replace("_load", ""),
                        kafkaBootstrap, safeTopic, concurrent, maxIntervalSeconds);

        JdbcTemplate jdbc = new JdbcTemplate(getDataSource());
        try {
            jdbc.execute(sql);
            log.info("Created Routine Load: {}.{}", safeDb, safeLoad);
        } catch (Exception e) {
            throw new RuntimeException("Failed to create Routine Load", e);
        }
    }

    public String getRoutineLoadStatus(String database, String loadName) {
        JdbcTemplate jdbc = new JdbcTemplate(getDataSource());
        try {
            return jdbc.queryForObject(
                "SELECT State, RunningTxnNumber FROM information_schema.routine_load WHERE RoutineLoadName = ?",
                String.class, loadName
            );
        } catch (Exception e) {
            log.warn("Failed to get Routine Load status: {}", loadName);
            return "UNKNOWN";
        }
    }
}

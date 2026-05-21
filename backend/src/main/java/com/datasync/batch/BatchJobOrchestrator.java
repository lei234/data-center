package com.datasync.batch;

import com.datasync.batch.dto.TableSyncConfig;
import com.datasync.datasource.DataSource;
import com.datasync.datasource.DataSourceService;
import com.datasync.datasource.dto.ColumnInfo;
import com.datasync.doris.DorisService;
import com.datasync.flink.FlinkTaskService;
import com.datasync.infra.CryptoUtil;
import com.datasync.kafka.KafkaAdminService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;

import java.time.Instant;

@Component
public class BatchJobOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(BatchJobOrchestrator.class);

    private final BatchJobRepository batchJobRepository;
    private final SyncTaskRepository syncTaskRepository;
    private final TaskLogRepository taskLogRepository;
    private final DataSourceService dataSourceService;
    private final KafkaAdminService kafkaAdminService;
    private final FlinkTaskService flinkTaskService;
    private final DorisService dorisService;
    private final CryptoUtil cryptoUtil;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public BatchJobOrchestrator(BatchJobRepository batchJobRepository,
                                SyncTaskRepository syncTaskRepository,
                                TaskLogRepository taskLogRepository,
                                DataSourceService dataSourceService,
                                KafkaAdminService kafkaAdminService,
                                FlinkTaskService flinkTaskService,
                                DorisService dorisService,
                                CryptoUtil cryptoUtil) {
        this.batchJobRepository = batchJobRepository;
        this.syncTaskRepository = syncTaskRepository;
        this.taskLogRepository = taskLogRepository;
        this.dataSourceService = dataSourceService;
        this.kafkaAdminService = kafkaAdminService;
        this.flinkTaskService = flinkTaskService;
        this.dorisService = dorisService;
        this.cryptoUtil = cryptoUtil;
    }

    @Async
    public void executeBatch(Long batchJobId) {
        BatchJob job = batchJobRepository.findById(batchJobId)
                .orElseThrow(() -> new IllegalArgumentException("BatchJob not found: " + batchJobId));

        job.setStatus(SyncTaskStatus.RUNNING);
        batchJobRepository.save(job);

        DataSource ds = dataSourceService.getById(job.getDataSourceId())
                .orElseThrow(() -> new IllegalArgumentException("DataSource not found"));
        String dbPassword = cryptoUtil.decrypt(ds.getPasswordEncrypted());

        for (SyncTask task : job.getTasks()) {
            boolean success = false;
            for (int attempt = 1; attempt <= 2; attempt++) {
                try {
                    processSingleTask(task, ds, dbPassword);
                    success = true;
                    break;
                } catch (Exception e) {
                    if (attempt < 2) {
                        log.warn("Task failed, auto-retrying (attempt 1/2): {}.{} - {}",
                                task.getSchemaName(), task.getTableName(), e.getMessage());
                        logTask(task, "WARN", "Attempt " + attempt + " failed, auto-retrying: " + e.getMessage());
                        try {
                            Thread.sleep(3000);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                        }
                    } else {
                        task.setStatus(SyncTaskStatus.FAILED);
                        task.setErrorMessage(e.getMessage());
                        logTask(task, "ERROR", "All retries failed: " + e.getMessage());
                        log.error("Failed to process task {}.{} after 2 attempts", task.getSchemaName(), task.getTableName(), e);
                        job.setFailedTables(job.getFailedTables() + 1);
                    }
                }
            }
            if (success) {
                job.setCompletedTables(job.getCompletedTables() + 1);
            }
            syncTaskRepository.save(task);
            batchJobRepository.save(job);
        }

        job.setStatus(job.getFailedTables() > 0 ? SyncTaskStatus.FAILED : SyncTaskStatus.SUCCESS);
        batchJobRepository.save(job);
    }

    void processSingleTask(SyncTask task, DataSource ds, String dbPassword) {
        try {
            TableSyncConfig config = objectMapper.readValue(task.getConfigJson(), TableSyncConfig.class);
            String dorisDb = "dwd_" + ds.getName().toLowerCase();
            String dorisTable = config.tableName().toLowerCase();
            String kafkaTopic = "cdc_" + ds.getName().toLowerCase() + "_" + config.tableName().toLowerCase();
            String routineLoadName = dorisTable + "_load";

            // Fetch actual column metadata from the source table
            ColumnInfo columnInfo = dataSourceService.getTableSchema(
                    ds.getId(), task.getSchemaName(), task.getTableName());

            logTask(task, "INFO", "Creating Kafka topic: " + kafkaTopic);
            kafkaAdminService.createTopic(kafkaTopic, config.kafkaPartitions(), config.kafkaReplicas());
            task.setKafkaTopic(kafkaTopic);

            logTask(task, "INFO", "Submitting Flink CDC job for " + kafkaTopic);
            String sql = flinkTaskService.generateCdcSql(
                    ds.getType().name().toLowerCase(),
                    ds.getJdbcUrl(), ds.getUsername(), dbPassword,
                    task.getSchemaName(), task.getTableName(),
                    kafkaTopic, "localhost:9092",
                    columnInfo.columns(), columnInfo.primaryKeyColumns());
            String flinkJobId = flinkTaskService.submitSqlJob(
                    "cdc_" + task.getTableName(), sql);
            task.setFlinkJobId(flinkJobId);

            logTask(task, "INFO", "Creating Doris table: " + dorisDb + "." + dorisTable);
            String ddl = dorisService.generateCreateTableDdl(
                    dorisDb, dorisTable,
                    config.dorisPartitionKey(), config.dorisBuckets(),
                    DorisService.buildColumnMap(columnInfo));
            dorisService.createTable(dorisDb, dorisTable, ddl);
            task.setDorisDatabase(dorisDb);
            task.setDorisTable(dorisTable);

            logTask(task, "INFO", "Creating Routine Load: " + routineLoadName);
            dorisService.createRoutineLoad(
                    dorisDb, routineLoadName, kafkaTopic,
                    "localhost:9092",
                    config.routineLoadConcurrent(),
                    config.routineLoadMaxIntervalSeconds()
            );
            task.setRoutineLoadName(routineLoadName);

            task.setStatus(SyncTaskStatus.SUCCESS);
            logTask(task, "INFO", "Task completed successfully");
        } catch (Exception e) {
            throw new RuntimeException("Processing failed: " + e.getMessage(), e);
        }
    }

    public void retryTask(Long syncTaskId) {
        SyncTask task = syncTaskRepository.findById(syncTaskId)
                .orElseThrow(() -> new IllegalArgumentException("SyncTask not found: " + syncTaskId));

        DataSource ds = dataSourceService.getById(task.getBatchJob().getDataSourceId())
                .orElseThrow(() -> new IllegalArgumentException("DataSource not found"));
        String dbPassword = cryptoUtil.decrypt(ds.getPasswordEncrypted());

        task.setStatus(SyncTaskStatus.RUNNING);
        task.setErrorMessage(null);
        syncTaskRepository.save(task);

        try {
            processSingleTask(task, ds, dbPassword);
            syncTaskRepository.save(task);
        } catch (Exception e) {
            task.setStatus(SyncTaskStatus.FAILED);
            task.setErrorMessage(e.getMessage());
            logTask(task, "ERROR", "Retry failed: " + e.getMessage());
            syncTaskRepository.save(task);
            throw new IllegalStateException("Retry failed: " + e.getMessage(), e);
        }
    }

    private void logTask(SyncTask task, String level, String message) {
        TaskLog taskLog = new TaskLog();
        taskLog.setTask(task);
        taskLog.setLevel(level);
        taskLog.setMessage(message);
        taskLog.setTimestamp(Instant.now());
        taskLogRepository.save(taskLog);
    }
}

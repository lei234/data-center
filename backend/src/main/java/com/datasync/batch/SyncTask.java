package com.datasync.batch;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "sync_task")
public class SyncTask {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "batch_job_id", nullable = false)
    private BatchJob batchJob;

    @Column(name = "schema_name", nullable = false)
    private String schemaName;

    @Column(name = "table_name", nullable = false)
    private String tableName;

    @Column(name = "kafka_topic")
    private String kafkaTopic;

    @Column(name = "doris_database")
    private String dorisDatabase;

    @Column(name = "doris_table")
    private String dorisTable;

    @Column(name = "flink_job_id")
    private String flinkJobId;

    @Column(name = "routine_load_name")
    private String routineLoadName;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private SyncTaskStatus status = SyncTaskStatus.PENDING;

    @Column(columnDefinition = "TEXT")
    private String configJson;

    @Column(columnDefinition = "TEXT")
    private String errorMessage;

    @Column(nullable = false)
    private Instant createdAt = Instant.now();

    public SyncTask() {}

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public BatchJob getBatchJob() { return batchJob; }
    public void setBatchJob(BatchJob batchJob) { this.batchJob = batchJob; }
    public String getSchemaName() { return schemaName; }
    public void setSchemaName(String schemaName) { this.schemaName = schemaName; }
    public String getTableName() { return tableName; }
    public void setTableName(String tableName) { this.tableName = tableName; }
    public String getKafkaTopic() { return kafkaTopic; }
    public void setKafkaTopic(String kafkaTopic) { this.kafkaTopic = kafkaTopic; }
    public String getDorisDatabase() { return dorisDatabase; }
    public void setDorisDatabase(String dorisDatabase) { this.dorisDatabase = dorisDatabase; }
    public String getDorisTable() { return dorisTable; }
    public void setDorisTable(String dorisTable) { this.dorisTable = dorisTable; }
    public String getFlinkJobId() { return flinkJobId; }
    public void setFlinkJobId(String flinkJobId) { this.flinkJobId = flinkJobId; }
    public String getRoutineLoadName() { return routineLoadName; }
    public void setRoutineLoadName(String routineLoadName) { this.routineLoadName = routineLoadName; }
    public SyncTaskStatus getStatus() { return status; }
    public void setStatus(SyncTaskStatus status) { this.status = status; }
    public String getConfigJson() { return configJson; }
    public void setConfigJson(String configJson) { this.configJson = configJson; }
    public String getErrorMessage() { return errorMessage; }
    public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
}

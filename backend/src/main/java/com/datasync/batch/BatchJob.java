package com.datasync.batch;

import jakarta.persistence.*;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

@Entity
@Table(name = "batch_job")
public class BatchJob {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String name;

    @Column(nullable = false)
    private Long dataSourceId;

    @Column(nullable = false)
    private int totalTables;

    @Column(nullable = false)
    private int completedTables;

    @Column(nullable = false)
    private int failedTables;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private SyncTaskStatus status = SyncTaskStatus.PENDING;

    @OneToMany(mappedBy = "batchJob", cascade = CascadeType.ALL, orphanRemoval = true)
    private List<SyncTask> tasks = new ArrayList<>();

    @Column(nullable = false)
    private Instant createdAt = Instant.now();

    public BatchJob() {}

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    public Long getDataSourceId() { return dataSourceId; }
    public void setDataSourceId(Long dataSourceId) { this.dataSourceId = dataSourceId; }
    public int getTotalTables() { return totalTables; }
    public void setTotalTables(int totalTables) { this.totalTables = totalTables; }
    public int getCompletedTables() { return completedTables; }
    public void setCompletedTables(int completedTables) { this.completedTables = completedTables; }
    public int getFailedTables() { return failedTables; }
    public void setFailedTables(int failedTables) { this.failedTables = failedTables; }
    public SyncTaskStatus getStatus() { return status; }
    public void setStatus(SyncTaskStatus status) { this.status = status; }
    public List<SyncTask> getTasks() { return tasks; }
    public void setTasks(List<SyncTask> tasks) { this.tasks = tasks; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
}

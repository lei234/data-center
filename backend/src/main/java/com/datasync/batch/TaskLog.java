package com.datasync.batch;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "task_log")
public class TaskLog {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "task_id")
    private SyncTask task;

    @Column(nullable = false)
    private String level;

    @Column(nullable = false)
    private Instant timestamp = Instant.now();

    @Column(nullable = false, columnDefinition = "TEXT")
    private String message;

    public TaskLog() {}

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public SyncTask getTask() { return task; }
    public void setTask(SyncTask task) { this.task = task; }
    public String getLevel() { return level; }
    public void setLevel(String level) { this.level = level; }
    public Instant getTimestamp() { return timestamp; }
    public void setTimestamp(Instant timestamp) { this.timestamp = timestamp; }
    public String getMessage() { return message; }
    public void setMessage(String message) { this.message = message; }
}

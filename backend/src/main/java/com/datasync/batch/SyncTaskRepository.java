package com.datasync.batch;

import org.springframework.data.jpa.repository.JpaRepository;
import java.util.List;

public interface SyncTaskRepository extends JpaRepository<SyncTask, Long> {
    List<SyncTask> findByBatchJobId(Long batchJobId);
    List<SyncTask> findByStatus(SyncTaskStatus status);
}

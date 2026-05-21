package com.datasync.batch;

import org.springframework.data.jpa.repository.JpaRepository;
import java.util.List;

public interface BatchJobRepository extends JpaRepository<BatchJob, Long> {
    List<BatchJob> findByDataSourceId(Long dataSourceId);
    List<BatchJob> findByStatus(SyncTaskStatus status);
}

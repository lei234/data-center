package com.datasync.batch;

import org.springframework.data.jpa.repository.JpaRepository;
import java.util.List;

public interface TaskLogRepository extends JpaRepository<TaskLog, Long> {
    List<TaskLog> findByTaskIdOrderByTimestampDesc(Long taskId);
}

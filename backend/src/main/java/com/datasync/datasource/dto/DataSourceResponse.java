package com.datasync.datasource.dto;

import com.datasync.datasource.DataSource;
import com.datasync.datasource.DataSourceType;
import java.time.Instant;

public record DataSourceResponse(
    Long id,
    String name,
    DataSourceType type,
    String jdbcUrl,
    String username,
    String description,
    Instant createdAt
) {
    public static DataSourceResponse from(DataSource entity) {
        return new DataSourceResponse(
            entity.getId(),
            entity.getName(),
            entity.getType(),
            entity.getJdbcUrl(),
            entity.getUsername(),
            entity.getDescription(),
            entity.getCreatedAt()
        );
    }
}

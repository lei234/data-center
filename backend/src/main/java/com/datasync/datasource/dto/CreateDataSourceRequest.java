package com.datasync.datasource.dto;

import com.datasync.datasource.DataSourceType;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record CreateDataSourceRequest(
    @NotBlank String name,
    @NotNull DataSourceType type,
    @NotBlank String jdbcUrl,
    @NotBlank String username,
    @NotBlank String password,
    String description
) {}

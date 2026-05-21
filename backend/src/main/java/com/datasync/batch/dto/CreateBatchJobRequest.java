package com.datasync.batch.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;

import java.util.List;

public record CreateBatchJobRequest(
    @NotBlank String name,
    @NotNull Long dataSourceId,
    @NotEmpty List<TableSyncConfig> tableConfigs
) {}

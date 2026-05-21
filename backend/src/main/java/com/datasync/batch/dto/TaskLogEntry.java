package com.datasync.batch.dto;

public record TaskLogEntry(
    String timestamp,
    String level,
    String message
) {}

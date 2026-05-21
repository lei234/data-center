package com.datasync.batch;

public enum SyncTaskStatus {
    PENDING,
    RUNNING,
    SUCCESS,
    FAILED,
    STOPPED,
    RETRYING
}

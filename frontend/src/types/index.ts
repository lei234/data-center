export interface DataSource {
  id: number;
  name: string;
  type: 'MYSQL' | 'POSTGRESQL' | 'ORACLE';
  jdbcUrl: string;
  username: string;
  description?: string;
  createdAt: string;
}

export interface TableInfo {
  schemaName: string;
  tableName: string;
  tableComment: string;
  columnCount: number;
  estimatedRows: number;
}

export interface ColumnDetail {
  name: string;
  typeName: string;
  jdbcType: number;
  nullable: boolean;
  comment: string;
}

export interface IndexInfo {
  name: string;
  columns: string[];
  unique: boolean;
}

export interface ColumnInfo {
  schemaName: string;
  tableName: string;
  columns: ColumnDetail[];
  primaryKeyColumns: string[];
  indexes: IndexInfo[];
  estimatedRows: number;
}

export interface AnalysisResult {
  tableName: string;
  kafka: { partitions: number; replicas: number; reason: string };
  doris: { partitionKey: string; buckets: number; reason: string };
  model: { type: string; reason: string };
  routineLoad: { desiredConcurrentNumber: number; maxBatchIntervalSeconds: number; reason: string };
  analysisDimensions: string[];
  rawResponse: string;
}

export interface TableSyncConfig {
  schemaName: string;
  tableName: string;
  kafkaPartitions: number;
  kafkaReplicas: number;
  dorisPartitionKey: string;
  dorisBuckets: number;
  modelType: string;
  routineLoadConcurrent: number;
  routineLoadMaxIntervalSeconds: number;
}

export interface TaskSummary {
  taskId: number;
  schemaName: string;
  tableName: string;
  status: string;
  errorMessage: string | null;
}

export interface BatchJobResponse {
  id: number;
  name: string;
  totalTables: number;
  completedTables: number;
  failedTables: number;
  status: string;
  tasks: TaskSummary[];
  createdAt: string;
}

export interface TaskLogEntry {
  timestamp: string;
  level: string;
  message: string;
}

export interface RoutineLoadStatus {
  taskId: number;
  tableName: string;
  routineLoadName: string;
  status: string;
}

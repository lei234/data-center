import { apiClient } from './client';
import type { AnalysisResult, ColumnInfo } from '../types';

export const aiApi = {
  analyze: (data: { schemaName: string; tableName: string; schema: ColumnInfo; dataSourceType: string }) =>
    apiClient.post<AnalysisResult>('/ai/analyze', data),
  batchAnalyze: (data: Array<{ schemaName: string; tableName: string; schema: ColumnInfo; dataSourceType: string }>) =>
    apiClient.post<AnalysisResult[]>('/ai/batch-analyze', data),
};

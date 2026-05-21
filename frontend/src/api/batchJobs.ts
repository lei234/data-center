import { apiClient } from './client';
import type { BatchJobResponse, RoutineLoadStatus, TableSyncConfig } from '../types';

export const batchJobApi = {
  create: (data: { name: string; dataSourceId: number; tableConfigs: TableSyncConfig[] }) =>
    apiClient.post<BatchJobResponse>('/batch-jobs', data),
  list: () => apiClient.get<BatchJobResponse[]>('/batch-jobs'),
  getById: (id: number) => apiClient.get<BatchJobResponse>(`/batch-jobs/${id}`),
  getRoutineLoadStatus: (id: number) => apiClient.get<RoutineLoadStatus[]>(`/batch-jobs/${id}/routine-load-status`),
};

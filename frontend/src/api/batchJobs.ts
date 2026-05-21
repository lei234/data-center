import { apiClient } from './client';
import type { BatchJobResponse, TableSyncConfig } from '../types';

export const batchJobApi = {
  create: (data: { name: string; dataSourceId: number; tableConfigs: TableSyncConfig[] }) =>
    apiClient.post<BatchJobResponse>('/batch-jobs', data),
  list: () => apiClient.get<BatchJobResponse[]>('/batch-jobs'),
  getById: (id: number) => apiClient.get<BatchJobResponse>(`/batch-jobs/${id}`),
};

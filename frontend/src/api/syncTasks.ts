import { apiClient } from './client';
import type { TaskLogEntry } from '../types';

export const syncTaskApi = {
  list: (batchJobId?: number) => apiClient.get(`/sync-tasks${batchJobId !== undefined ? `?batchJobId=${batchJobId}` : ''}`),
  getById: (id: number) => apiClient.get(`/sync-tasks/${id}`),
  start: (id: number) => apiClient.put(`/sync-tasks/${id}/start`),
  stop: (id: number) => apiClient.put(`/sync-tasks/${id}/stop`),
  getLogs: (id: number) => apiClient.get<TaskLogEntry[]>(`/sync-tasks/${id}/logs`),
  retry: (id: number) => apiClient.post(`/sync-tasks/${id}/retry`),
};

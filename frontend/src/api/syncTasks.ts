import { apiClient } from './client';

export const syncTaskApi = {
  list: (batchJobId: number) => apiClient.get(`/sync-tasks?batchJobId=${batchJobId}`),
  getById: (id: number) => apiClient.get(`/sync-tasks/${id}`),
  start: (id: number) => apiClient.put(`/sync-tasks/${id}/start`),
  stop: (id: number) => apiClient.put(`/sync-tasks/${id}/stop`),
  getLogs: (id: number) => apiClient.get<string[]>(`/sync-tasks/${id}/logs`),
};

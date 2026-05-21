import { apiClient } from './client';
import type { DataSource, TableInfo, ColumnInfo } from '../types';

export const datasourceApi = {
  list: () => apiClient.get<DataSource[]>('/datasources'),
  getById: (id: number) => apiClient.get<DataSource>(`/datasources/${id}`),
  create: (data: { name: string; type: string; jdbcUrl: string; username: string; password: string; description?: string }) =>
    apiClient.post<DataSource>('/datasources', data),
  update: (id: number, data: any) => apiClient.put<DataSource>(`/datasources/${id}`, data),
  delete: (id: number) => apiClient.delete(`/datasources/${id}`),
  testConnection: (id: number) => apiClient.post<{ success: boolean }>(`/datasources/${id}/test`),
  listTables: (id: number) => apiClient.get<TableInfo[]>(`/datasources/${id}/tables`),
  getTableSchema: (id: number, schemaName: string, tableName: string) =>
    apiClient.get<ColumnInfo>(`/datasources/${id}/tables/schema`, { params: { schemaName, tableName } }),
};

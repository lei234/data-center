import { Table, Card, Tag, Space, Button } from 'antd';
import { useQuery } from '@tanstack/react-query';
import { ReloadOutlined } from '@ant-design/icons';
import { batchJobApi } from '../api/batchJobs';
import type { BatchJobResponse } from '../types';

const statusColor: Record<string, string> = {
  PENDING: 'default',
  RUNNING: 'processing',
  SUCCESS: 'success',
  FAILED: 'error',
  STOPPED: 'warning',
};

export default function TaskMonitorPage() {
  const { data: jobs, isLoading, refetch } = useQuery({
    queryKey: ['batch-jobs'],
    queryFn: () => batchJobApi.list().then(r => r.data),
    refetchInterval: 5000,
  });

  const columns = [
    { title: '任务名称', dataIndex: 'name', key: 'name' },
    {
      title: '状态',
      dataIndex: 'status',
      key: 'status',
      render: (s: string) => <Tag color={statusColor[s] || 'default'}>{s}</Tag>,
    },
    { title: '总表数', dataIndex: 'totalTables', key: 'totalTables', width: 100 },
    {
      title: '成功',
      dataIndex: 'completedTables',
      key: 'completedTables',
      width: 80,
      render: (v: number) => <Tag color="success">{v}</Tag>,
    },
    {
      title: '失败',
      dataIndex: 'failedTables',
      key: 'failedTables',
      width: 80,
      render: (v: number) => v > 0 ? <Tag color="error">{v}</Tag> : <Tag>0</Tag>,
    },
    { title: '创建时间', dataIndex: 'createdAt', key: 'createdAt', width: 180, render: (d: string) => new Date(d).toLocaleString() },
    {
      title: '子任务',
      key: 'tasks',
      render: (record: BatchJobResponse) => (
        <Space size={4} wrap>
          {record.tasks.map(t => (
            <Tag key={t.taskId} color={statusColor[t.status] || 'default'}>
              {t.tableName}: {t.status}
            </Tag>
          ))}
        </Space>
      ),
    },
  ];

  return (
    <Card title="任务监控"
      extra={<Button icon={<ReloadOutlined />} onClick={() => refetch()}>刷新</Button>}>
      <Table columns={columns} dataSource={jobs} loading={isLoading}
        rowKey="id" expandable={{
          expandedRowRender: (record: BatchJobResponse) => (
            <Table dataSource={record.tasks} rowKey="taskId" pagination={false} size="small"
              columns={[
                { title: '表名', dataIndex: 'tableName', key: 'tableName' },
                { title: 'Schema', dataIndex: 'schemaName', key: 'schemaName' },
                { title: '状态', dataIndex: 'status', key: 'status', render: (s: string) => <Tag color={statusColor[s]}>{s}</Tag> },
                { title: '错误信息', dataIndex: 'errorMessage', key: 'errorMessage', ellipsis: true },
              ]} />
          ),
        }} />
    </Card>
  );
}

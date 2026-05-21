import { useState } from 'react';
import { Table, Card, Tag, Space, Button, Modal, List, message } from 'antd';
import { useQuery } from '@tanstack/react-query';
import { ReloadOutlined, PlayCircleOutlined, StopOutlined, RedoOutlined, FileTextOutlined, InfoCircleOutlined } from '@ant-design/icons';
import { batchJobApi } from '../api/batchJobs';
import { syncTaskApi } from '../api/syncTasks';
import type { BatchJobResponse, TaskSummary, TaskLogEntry } from '../types';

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

  const [logModalVisible, setLogModalVisible] = useState(false);
  const [logData, setLogData] = useState<TaskLogEntry[]>([]);
  const [logLoading, setLogLoading] = useState(false);

  const handleStart = async (taskId: number) => {
    try {
      await syncTaskApi.start(taskId);
      message.success('Task started');
      refetch();
    } catch {
      message.error('Failed to start task');
    }
  };

  const handleStop = (taskId: number) => {
    Modal.confirm({
      title: '确认停止',
      content: '确定要停止此任务吗？',
      onOk: async () => {
        try {
          await syncTaskApi.stop(taskId);
          message.success('Task stopped');
          refetch();
        } catch {
          message.error('Failed to stop task');
        }
      },
    });
  };

  const handleRetry = async (taskId: number) => {
    try {
      await syncTaskApi.retry(taskId);
      message.success('Task retry initiated');
      refetch();
    } catch {
      message.error('Failed to retry task');
    }
  };

  const handleViewLogs = async (taskId: number) => {
    setLogLoading(true);
    setLogModalVisible(true);
    try {
      const res = await syncTaskApi.getLogs(taskId);
      setLogData(res.data);
    } catch {
      message.error('Failed to fetch logs');
      setLogData([]);
    } finally {
      setLogLoading(false);
    }
  };

  const handleRoutineLoadStatus = async (jobId: number, task: TaskSummary) => {
    try {
      const res = await batchJobApi.getRoutineLoadStatus(jobId);
      const status = res.data.find(s => s.taskId === task.taskId);
      if (status) {
        message.info(`Routine Load [${status.routineLoadName}]: ${status.status}`);
      } else {
        message.info('该任务未配置 Routine Load');
      }
    } catch {
      message.error('获取 Routine Load 状态失败');
    }
  };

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
      render: (v: number) => (v > 0 ? <Tag color="error">{v}</Tag> : <Tag>0</Tag>),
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

  const expandedTaskColumns = (jobId: number) => [
    { title: '表名', dataIndex: 'tableName', key: 'tableName' },
    { title: 'Schema', dataIndex: 'schemaName', key: 'schemaName' },
    {
      title: '状态',
      dataIndex: 'status',
      key: 'status',
      render: (s: string) => <Tag color={statusColor[s] || 'default'}>{s}</Tag>,
    },
    { title: '错误信息', dataIndex: 'errorMessage', key: 'errorMessage', ellipsis: true },
    {
      title: '操作',
      key: 'actions',
      render: (_: unknown, task: TaskSummary) => (
        <Space size="small">
          <Button
            size="small"
            icon={<PlayCircleOutlined />}
            disabled={task.status !== 'STOPPED'}
            onClick={() => handleStart(task.taskId)}
          />
          <Button
            size="small"
            icon={<StopOutlined />}
            disabled={task.status !== 'RUNNING'}
            onClick={() => handleStop(task.taskId)}
          />
          <Button
            size="small"
            icon={<RedoOutlined />}
            disabled={task.status !== 'FAILED'}
            onClick={() => handleRetry(task.taskId)}
          />
          <Button
            size="small"
            icon={<FileTextOutlined />}
            onClick={() => handleViewLogs(task.taskId)}
          />
          <Button
            size="small"
            icon={<InfoCircleOutlined />}
            onClick={() => handleRoutineLoadStatus(jobId, task)}
          >
            RL状态
          </Button>
        </Space>
      ),
    },
  ];

  return (
    <>
      <Card
        title="任务监控"
        extra={<Button icon={<ReloadOutlined />} onClick={() => refetch()}>刷新</Button>}
      >
        <Table
          columns={columns}
          dataSource={jobs}
          loading={isLoading}
          rowKey="id"
          expandable={{
            expandedRowRender: (record: BatchJobResponse) => (
              <Table
                dataSource={record.tasks}
                rowKey="taskId"
                pagination={false}
                size="small"
                columns={expandedTaskColumns(record.id)}
              />
            ),
          }}
        />
      </Card>
      <Modal
        title="任务日志"
        open={logModalVisible}
        onCancel={() => setLogModalVisible(false)}
        footer={null}
        width={700}
      >
        <List
          loading={logLoading}
          dataSource={logData}
          renderItem={(item: TaskLogEntry) => (
            <List.Item>
              <List.Item.Meta
                title={
                  <Space>
                    <Tag color={item.level === 'ERROR' ? 'error' : 'blue'}>{item.level}</Tag>
                    <span style={{ fontSize: 12, color: '#999' }}>{item.timestamp}</span>
                  </Space>
                }
                description={item.message}
              />
            </List.Item>
          )}
          locale={{ emptyText: '暂无日志' }}
        />
      </Modal>
    </>
  );
}

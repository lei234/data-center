import { useState } from 'react';
import { useLocation, useNavigate } from 'react-router-dom';
import { Card, Table, Button, InputNumber, Select, Input, Tag, Steps, Progress, Space, message, Empty } from 'antd';
import { useMutation, useQuery } from '@tanstack/react-query';
import { SendOutlined } from '@ant-design/icons';
import { batchJobApi } from '../api/batchJobs';
import type { AnalysisResult, TableSyncConfig } from '../types';

interface EditableConfig {
  tableName: string;
  schemaName: string;
  kafkaPartitions: number;
  kafkaReplicas: number;
  dorisPartitionKey: string;
  dorisBuckets: number;
  modelType: string;
  routineLoadConcurrent: number;
  routineLoadMaxIntervalSeconds: number;
}

const statusColor: Record<string, string> = {
  PENDING: 'default',
  RUNNING: 'processing',
  SUCCESS: 'success',
  FAILED: 'error',
  STOPPED: 'warning',
};

const modelTypeOptions = [
  { label: '事实表', value: 'fact' },
  { label: '维度表', value: 'dimension' },
  { label: '雪花模型', value: 'snowflake' },
];

export default function BatchJobPage() {
  const location = useLocation();
  const navigate = useNavigate();
  const state = location.state as {
    results: AnalysisResult[];
    schemaMap: Record<string, string>;
    dataSourceId: number;
    dataSourceName: string;
  } | null;

  const [stage, setStage] = useState<'config' | 'progress'>('config');
  const [batchJobName, setBatchJobName] = useState('');
  const [batchJobId, setBatchJobId] = useState<number | null>(null);
  const [editableConfigs, setEditableConfigs] = useState<EditableConfig[]>(() => {
    if (!state?.results) return [];
    return state.results.map(r => ({
      tableName: r.tableName,
      schemaName: state.schemaMap[r.tableName] || '',
      kafkaPartitions: r.kafka.partitions,
      kafkaReplicas: r.kafka.replicas,
      dorisPartitionKey: r.doris.partitionKey,
      dorisBuckets: r.doris.buckets,
      modelType: r.model.type,
      routineLoadConcurrent: r.routineLoad.desiredConcurrentNumber,
      routineLoadMaxIntervalSeconds: r.routineLoad.maxBatchIntervalSeconds,
    }));
  });

  const handleConfigChange = (index: number, field: keyof EditableConfig, value: string | number) => {
    setEditableConfigs(prev => {
      const next = [...prev];
      next[index] = { ...next[index], [field]: value as never };
      return next;
    });
  };

  const configColumns = [
    {
      title: '表名',
      dataIndex: 'tableName',
      key: 'tableName',
      width: 180,
      render: (val: string) => <strong>{val}</strong>,
    },
    {
      title: 'Kafka 分区',
      dataIndex: 'kafkaPartitions',
      key: 'kafkaPartitions',
      width: 110,
      render: (val: number, _: EditableConfig, index: number) => (
        <InputNumber
          min={1}
          max={64}
          value={val}
          onChange={v => handleConfigChange(index, 'kafkaPartitions', v ?? 1)}
        />
      ),
    },
    {
      title: 'Kafka 副本',
      dataIndex: 'kafkaReplicas',
      key: 'kafkaReplicas',
      width: 110,
      render: (val: number, _: EditableConfig, index: number) => (
        <InputNumber
          min={1}
          max={5}
          value={val}
          onChange={v => handleConfigChange(index, 'kafkaReplicas', v ?? 1)}
        />
      ),
    },
    {
      title: 'Doris 分区键',
      dataIndex: 'dorisPartitionKey',
      key: 'dorisPartitionKey',
      width: 150,
      render: (val: string, _: EditableConfig, index: number) => (
        <Input
          value={val}
          onChange={e => handleConfigChange(index, 'dorisPartitionKey', e.target.value)}
        />
      ),
    },
    {
      title: 'Doris 分桶',
      dataIndex: 'dorisBuckets',
      key: 'dorisBuckets',
      width: 110,
      render: (val: number, _: EditableConfig, index: number) => (
        <InputNumber
          min={1}
          max={256}
          value={val}
          onChange={v => handleConfigChange(index, 'dorisBuckets', v ?? 1)}
        />
      ),
    },
    {
      title: '模型类型',
      dataIndex: 'modelType',
      key: 'modelType',
      width: 130,
      render: (val: string, _: EditableConfig, index: number) => (
        <Select
          value={val}
          onChange={v => handleConfigChange(index, 'modelType', v)}
          style={{ width: 110 }}
          options={modelTypeOptions}
        />
      ),
    },
    {
      title: 'Routine Load 并发',
      dataIndex: 'routineLoadConcurrent',
      key: 'routineLoadConcurrent',
      width: 130,
      render: (val: number, _: EditableConfig, index: number) => (
        <InputNumber
          min={1}
          max={20}
          value={val}
          onChange={v => handleConfigChange(index, 'routineLoadConcurrent', v ?? 1)}
        />
      ),
    },
    {
      title: '最大间隔(s)',
      dataIndex: 'routineLoadMaxIntervalSeconds',
      key: 'routineLoadMaxIntervalSeconds',
      width: 115,
      render: (val: number, _: EditableConfig, index: number) => (
        <InputNumber
          min={1}
          max={300}
          value={val}
          onChange={v => handleConfigChange(index, 'routineLoadMaxIntervalSeconds', v ?? 1)}
        />
      ),
    },
  ];

  const taskColumns = [
    { title: '表名', dataIndex: 'tableName', key: 'tableName', width: 200 },
    { title: 'Schema', dataIndex: 'schemaName', key: 'schemaName', width: 150 },
    {
      title: '状态',
      dataIndex: 'status',
      key: 'status',
      width: 120,
      render: (s: string) => <Tag color={statusColor[s] || 'default'}>{s}</Tag>,
    },
    { title: '错误信息', dataIndex: 'errorMessage', key: 'errorMessage', ellipsis: true },
  ];

  const submitMutation = useMutation({
    mutationFn: (data: { name: string; dataSourceId: number; tableConfigs: TableSyncConfig[] }) =>
      batchJobApi.create(data).then(r => r.data),
    onSuccess: (data) => {
      setBatchJobId(data.id);
      setStage('progress');
      message.success('批量任务已提交');
    },
    onError: () => message.error('提交失败'),
  });

  const handleSubmit = () => {
    if (!batchJobName.trim()) {
      message.warning('请输入批量任务名称');
      return;
    }
    if (!state) return;
    const tableConfigs: TableSyncConfig[] = editableConfigs.map(c => ({
      schemaName: c.schemaName,
      tableName: c.tableName,
      kafkaPartitions: c.kafkaPartitions,
      kafkaReplicas: c.kafkaReplicas,
      dorisPartitionKey: c.dorisPartitionKey,
      dorisBuckets: c.dorisBuckets,
      modelType: c.modelType,
      routineLoadConcurrent: c.routineLoadConcurrent,
      routineLoadMaxIntervalSeconds: c.routineLoadMaxIntervalSeconds,
    }));
    submitMutation.mutate({
      name: batchJobName.trim(),
      dataSourceId: state.dataSourceId,
      tableConfigs,
    });
  };

  const { data: jobData } = useQuery({
    queryKey: ['batch-job', batchJobId],
    queryFn: () => batchJobApi.getById(batchJobId!).then(r => r.data),
    enabled: stage === 'progress' && batchJobId !== null,
    refetchInterval: 3000,
  });

  // --- Direct navigation (no state) ---
  if (!state) {
    return (
      <Card title="批量任务">
        <Empty description="没有可用的分析结果，请先进行 AI 分析" />
        <Button type="primary" onClick={() => navigate('/table-selector')}>
          前往表选择
        </Button>
      </Card>
    );
  }

  // --- Stage 1: Parameter Configuration ---
  if (stage === 'config') {
    return (
      <Card title={`批量任务 - ${state.dataSourceName}`}>
        <Steps
          current={0}
          style={{ marginBottom: 24 }}
          items={[{ title: '参数配置' }, { title: '任务执行' }]}
        />
        <Space direction="vertical" style={{ width: '100%' }} size="large">
          <Space>
            <span>批量任务名称:</span>
            <Input
              style={{ width: 300 }}
              placeholder="输入批量任务名称"
              value={batchJobName}
              onChange={e => setBatchJobName(e.target.value)}
            />
          </Space>

          <Table
            dataSource={editableConfigs.map((c, i) => ({ ...c, key: i }))}
            columns={configColumns}
            pagination={false}
            bordered
            size="small"
          />

          <Button
            type="primary"
            icon={<SendOutlined />}
            onClick={handleSubmit}
            loading={submitMutation.isPending}
            size="large"
          >
            提交批量任务
          </Button>
        </Space>
      </Card>
    );
  }

  // --- Stage 2: Progress Display ---
  const progressPercent = jobData
    ? Math.round(((jobData.completedTables + jobData.failedTables) / jobData.totalTables) * 100)
    : 0;

  return (
    <Card title={`任务执行 - ${jobData?.name || ''}`}>
      <Steps
        current={1}
        style={{ marginBottom: 24 }}
        items={[{ title: '参数配置' }, { title: '任务执行' }]}
      />
      {jobData ? (
        <>
          <Space style={{ marginBottom: 16 }}>
            <Tag>总表数: {jobData.totalTables}</Tag>
            <Tag color="success">完成: {jobData.completedTables}</Tag>
            <Tag color="error">失败: {jobData.failedTables}</Tag>
            <Tag color={statusColor[jobData.status] || 'default'}>
              状态: {jobData.status}
            </Tag>
          </Space>

          <Progress percent={progressPercent} style={{ marginBottom: 24 }} />

          <Table
            dataSource={jobData.tasks.map(t => ({ ...t, key: t.taskId }))}
            columns={taskColumns}
            pagination={false}
            size="small"
            bordered
          />
        </>
      ) : (
        <p>正在加载任务状态...</p>
      )}
    </Card>
  );
}

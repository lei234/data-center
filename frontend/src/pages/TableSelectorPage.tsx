import { useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { Card, Select, Table, Button, Space, message, Tag, Steps, Collapse } from 'antd';
import { useQuery, useMutation } from '@tanstack/react-query';
import { EyeOutlined, ThunderboltOutlined, SendOutlined } from '@ant-design/icons';
import { datasourceApi } from '../api/datasources';
import { aiApi } from '../api/ai';
import type { ColumnInfo, AnalysisResult } from '../types';
import TableDetailModal from './TableDetailModal';

export default function TableSelectorPage() {
  const navigate = useNavigate();
  const [selectedDs, setSelectedDs] = useState<number | null>(null);
  const [selectedRows, setSelectedRows] = useState<any[]>([]);
  const [detailOpen, setDetailOpen] = useState(false);
  const [detailSchema, setDetailSchema] = useState<ColumnInfo | null>(null);
  const [currentStep, setCurrentStep] = useState(0);
  const [analysisResults, setAnalysisResults] = useState<AnalysisResult[]>([]);

  const { data: sources } = useQuery({
    queryKey: ['datasources'],
    queryFn: () => datasourceApi.list().then(r => r.data),
  });

  const { data: tables, isLoading } = useQuery({
    queryKey: ['tables', selectedDs],
    queryFn: () => selectedDs ? datasourceApi.listTables(selectedDs).then(r => r.data) : [],
    enabled: !!selectedDs,
  });

  const analyzeMutation = useMutation({
    mutationFn: async (configs: Array<{ schemaName: string; tableName: string; schema: ColumnInfo; dataSourceType: string }>) => {
      return aiApi.batchAnalyze(configs).then(r => r.data);
    },
    onSuccess: (data) => {
      setAnalysisResults(data);
      setCurrentStep(2);
      message.success(`AI 分析完成，共分析 ${data.length} 张表`);
    },
    onError: () => message.error('AI 分析失败'),
  });

  const handleAnalyze = async () => {
    setCurrentStep(1);
    message.loading('正在获取表结构并进行 AI 分析...', 0);
    const configs = [];
    const ds = sources?.find(s => s.id === selectedDs)!;
    for (const row of selectedRows) {
      const schema = await datasourceApi.getTableSchema(selectedDs!, row.schemaName, row.tableName)
        .then(r => r.data);
      configs.push({
        schemaName: row.schemaName,
        tableName: row.tableName,
        schema,
        dataSourceType: ds.type,
      });
    }
    analyzeMutation.mutate(configs);
  };

  const handleCreateBatchJob = () => {
    if (!selectedDs || analysisResults.length === 0) return;
    const ds = sources?.find(s => s.id === selectedDs);
    const schemaMap: Record<string, string> = {};
    selectedRows.forEach(r => {
      schemaMap[r.tableName] = r.schemaName;
    });
    navigate('/batch-job', {
      state: {
        results: analysisResults,
        schemaMap,
        dataSourceId: selectedDs,
        dataSourceName: ds?.name || '',
      },
    });
  };

  const tableColumns = [
    { title: 'Schema', dataIndex: 'schemaName', key: 'schemaName', width: 150 },
    { title: '表名', dataIndex: 'tableName', key: 'tableName' },
    { title: '注释', dataIndex: 'tableComment', key: 'tableComment' },
    { title: '列数', dataIndex: 'columnCount', key: 'columnCount', width: 80 },
    { title: '预估行数', dataIndex: 'estimatedRows', key: 'estimatedRows', width: 120 },
    {
      title: '操作', key: 'detail', width: 80,
      render: (_: any, record: any) => (
        <Button type="link" icon={<EyeOutlined />} onClick={() => {
          datasourceApi.getTableSchema(selectedDs!, record.schemaName, record.tableName)
            .then(r => { setDetailSchema(r.data); setDetailOpen(true); });
        }} />
      ),
    },
  ];

  return (
    <Card title="表选择 & AI 分析">
      <Steps current={currentStep} style={{ marginBottom: 24 }}
        items={[{ title: '选择数据源' }, { title: 'AI 分析中' }, { title: '分析完成' }]} />

      <Space style={{ marginBottom: 16 }}>
        <span>数据源:</span>
        <Select style={{ width: 250 }} placeholder="选择数据源"
          options={sources?.map(s => ({ label: s.name, value: s.id }))}
          onChange={setSelectedDs} />
        <Button type="primary" icon={<ThunderboltOutlined />}
          disabled={selectedRows.length === 0} onClick={handleAnalyze}
          loading={analyzeMutation.isPending}>
          AI 批量分析 ({selectedRows.length} 张表)
        </Button>
      </Space>

      <Table columns={tableColumns} dataSource={tables} loading={isLoading}
        rowKey={r => r.schemaName + '.' + r.tableName}
        rowSelection={{
          selectedRowKeys: selectedRows.map(r => r.schemaName + '.' + r.tableName),
          onChange: (_, rows) => setSelectedRows(rows),
        }} />

      {analysisResults.length > 0 && (
        <Card title="AI 分析结果" style={{ marginTop: 24 }}>
          <Collapse items={analysisResults.map(r => ({
            key: r.tableName,
            label: <Space><Tag color="blue">{r.tableName}</Tag><Tag>{r.model.type}</Tag></Space>,
            children: (
              <div>
                <p><b>Kafka:</b> {r.kafka.partitions} 分区, {r.kafka.replicas} 副本 — {r.kafka.reason}</p>
                <p><b>Doris:</b> 分区键={r.doris.partitionKey}, {r.doris.buckets} 分桶 — {r.doris.reason}</p>
                <p><b>Routine Load:</b> 并发={r.routineLoad.desiredConcurrentNumber}, 间隔={r.routineLoad.maxBatchIntervalSeconds}s</p>
                <p><b>可分析维度:</b> {r.analysisDimensions.join(', ')}</p>
              </div>
            ),
          }))} />
          <div style={{ marginTop: 16, textAlign: 'right' }}>
            <Button type="primary" icon={<SendOutlined />} onClick={handleCreateBatchJob}>
              创建批量任务
            </Button>
          </div>
        </Card>
      )}

      <TableDetailModal open={detailOpen} onClose={() => setDetailOpen(false)} schema={detailSchema} />
    </Card>
  );
}

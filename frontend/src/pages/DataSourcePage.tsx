import { useState } from 'react';
import { Card, Table, Button, Modal, Form, Input, Select, Space, message, Tag, Popconfirm } from 'antd';
import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query';
import { PlusOutlined } from '@ant-design/icons';
import { datasourceApi } from '../api/datasources';
import type { DataSource } from '../types';

type DatasourceFormData = {
  name: string;
  type: string;
  jdbcUrl: string;
  username: string;
  password: string;
  description?: string;
};

const typeOptions = [
  { label: 'MySQL', value: 'MYSQL' },
  { label: 'PostgreSQL', value: 'POSTGRESQL' },
  { label: 'Oracle', value: 'ORACLE' },
];

export default function DataSourcePage() {
  const queryClient = useQueryClient();
  const [form] = Form.useForm();
  const [modalOpen, setModalOpen] = useState(false);
  const [editRecord, setEditRecord] = useState<DataSource | null>(null);
  const [testingIds, setTestingIds] = useState<Set<number>>(new Set());

  const { data: sources, isLoading } = useQuery({
    queryKey: ['datasources'],
    queryFn: () => datasourceApi.list().then(r => r.data),
  });

  const createMutation = useMutation({
    mutationFn: datasourceApi.create,
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['datasources'] });
      message.success('数据源创建成功');
      setModalOpen(false);
      form.resetFields();
    },
  });

  const updateMutation = useMutation({
    mutationFn: ({ id, values }: { id: number; values: DatasourceFormData }) =>
      datasourceApi.update(id, values),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['datasources'] });
      message.success('数据源更新成功');
      setEditRecord(null);
      setModalOpen(false);
      form.resetFields();
    },
  });

  const deleteMutation = useMutation({
    mutationFn: datasourceApi.delete,
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['datasources'] });
      message.success('数据源已删除');
    },
  });

  const handleTest = async (id: number) => {
    setTestingIds(prev => new Set(prev).add(id));
    try {
      await datasourceApi.testConnection(id);
      message.success('连接成功');
    } catch {
      message.error('连接失败');
    } finally {
      setTestingIds(prev => {
        const next = new Set(prev);
        next.delete(id);
        return next;
      });
    }
  };

  const openEdit = (record: DataSource) => {
    setEditRecord(record);
    form.setFieldsValue(record);
    setModalOpen(true);
  };

  const closeModal = () => {
    setEditRecord(null);
    setModalOpen(false);
    form.resetFields();
  };

  const handleFinish = (values: DatasourceFormData) => {
    if (editRecord) {
      updateMutation.mutate({ id: editRecord.id, values });
    } else {
      createMutation.mutate(values);
    }
  };

  const isEditing = editRecord !== null;

  const columns = [
    { title: '名称', dataIndex: 'name', key: 'name' },
    {
      title: '类型',
      dataIndex: 'type',
      key: 'type',
      render: (t: string) => <Tag color="blue">{t}</Tag>,
    },
    { title: 'JDBC URL', dataIndex: 'jdbcUrl', key: 'jdbcUrl', ellipsis: true },
    { title: '描述', dataIndex: 'description', key: 'description' },
    {
      title: '创建时间',
      dataIndex: 'createdAt',
      key: 'createdAt',
      render: (d: string) => new Date(d).toLocaleString(),
    },
    {
      title: '操作',
      key: 'action',
      render: (_: unknown, record: DataSource) => (
        <Space>
          <Button type="link" onClick={() => openEdit(record)}>
            编辑
          </Button>
          <Button
            type="link"
            loading={testingIds.has(record.id)}
            onClick={() => handleTest(record.id)}
          >
            测试连接
          </Button>
          <Popconfirm title="确认删除?" onConfirm={() => deleteMutation.mutate(record.id)}>
            <Button type="link" danger>
              删除
            </Button>
          </Popconfirm>
        </Space>
      ),
    },
  ];

  return (
    <Card
      title="数据源管理"
      extra={
        <Button type="primary" icon={<PlusOutlined />} onClick={() => setModalOpen(true)}>
          添加数据源
        </Button>
      }
    >
      <Table columns={columns} dataSource={sources} loading={isLoading} rowKey="id" />

      <Modal
        title={isEditing ? '编辑数据源' : '添加数据源'}
        open={modalOpen}
        onCancel={closeModal}
        onOk={() => form.submit()}
        destroyOnClose
        confirmLoading={isEditing ? updateMutation.isPending : createMutation.isPending}
      >
        <Form form={form} layout="vertical" onFinish={handleFinish}>
          <Form.Item name="name" label="名称" rules={[{ required: true }]}>
            <Input placeholder="例如: production-mysql" />
          </Form.Item>
          <Form.Item name="type" label="类型" rules={[{ required: true }]}>
            <Select options={typeOptions} disabled={isEditing} />
          </Form.Item>
          <Form.Item name="jdbcUrl" label="JDBC URL" rules={[{ required: true }]}>
            <Input placeholder="jdbc:mysql://host:3306/db" />
          </Form.Item>
          <Form.Item name="username" label="用户名" rules={[{ required: true }]}>
            <Input />
          </Form.Item>
          <Form.Item name="password" label="密码" rules={[{ required: true }]}>
            <Input.Password />
          </Form.Item>
          <Form.Item name="description" label="描述">
            <Input />
          </Form.Item>
        </Form>
      </Modal>
    </Card>
  );
}

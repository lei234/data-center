import { useState } from 'react';
import { Card, Table, Button, Modal, Form, Input, Select, Space, message, Tag, Popconfirm } from 'antd';
import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query';
import { PlusOutlined } from '@ant-design/icons';
import { datasourceApi } from '../api/datasources';

const typeOptions = [
  { label: 'MySQL', value: 'MYSQL' },
  { label: 'PostgreSQL', value: 'POSTGRESQL' },
  { label: 'Oracle', value: 'ORACLE' },
];

export default function DataSourcePage() {
  const queryClient = useQueryClient();
  const [form] = Form.useForm();
  const [modalOpen, setModalOpen] = useState(false);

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

  const deleteMutation = useMutation({
    mutationFn: datasourceApi.delete,
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['datasources'] });
      message.success('数据源已删除');
    },
  });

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
    { title: '创建时间', dataIndex: 'createdAt', key: 'createdAt', render: (d: string) => new Date(d).toLocaleString() },
    {
      title: '操作',
      key: 'action',
      render: (_: any, record: any) => (
        <Space>
          <Popconfirm title="确认删除?" onConfirm={() => deleteMutation.mutate(record.id)}>
            <Button type="link" danger>删除</Button>
          </Popconfirm>
        </Space>
      ),
    },
  ];

  return (
    <Card
      title="数据源管理"
      extra={<Button type="primary" icon={<PlusOutlined />} onClick={() => setModalOpen(true)}>添加数据源</Button>}
    >
      <Table columns={columns} dataSource={sources} loading={isLoading} rowKey="id" />

      <Modal title="添加数据源" open={modalOpen} onCancel={() => setModalOpen(false)}
        onOk={() => form.submit()} destroyOnClose>
        <Form form={form} layout="vertical" onFinish={(values) => createMutation.mutate(values)}>
          <Form.Item name="name" label="名称" rules={[{ required: true }]}>
            <Input placeholder="例如: production-mysql" />
          </Form.Item>
          <Form.Item name="type" label="类型" rules={[{ required: true }]}>
            <Select options={typeOptions} />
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

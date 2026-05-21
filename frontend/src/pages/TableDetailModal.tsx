import { Modal, Table, Tag } from 'antd';
import type { ColumnInfo } from '../types';

interface Props {
  open: boolean;
  onClose: () => void;
  schema: ColumnInfo | null;
}

export default function TableDetailModal({ open, onClose, schema }: Props) {
  if (!schema) return null;

  const columns = [
    { title: '列名', dataIndex: 'name', key: 'name' },
    { title: '类型', dataIndex: 'typeName', key: 'typeName' },
    {
      title: '可空',
      dataIndex: 'nullable',
      key: 'nullable',
      render: (v: boolean) => v ? <Tag>YES</Tag> : <Tag color="red">NO</Tag>,
    },
    { title: '注释', dataIndex: 'comment', key: 'comment' },
  ];

  return (
    <Modal title={`${schema.schemaName}.${schema.tableName} 表结构`} open={open} onCancel={onClose}
      footer={null} width={800}>
      <h4>主键: {schema.primaryKeyColumns.join(', ') || '无'}</h4>
      <Table columns={columns} dataSource={schema.columns} rowKey="name" size="small" pagination={false} />
    </Modal>
  );
}

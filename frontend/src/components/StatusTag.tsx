import { Tag } from 'antd';

const statusColor: Record<string, string> = {
  PENDING: 'default',
  RUNNING: 'processing',
  SUCCESS: 'success',
  FAILED: 'error',
  STOPPED: 'warning',
  RETRYING: 'warning',
};

export function StatusTag({ status }: { status: string }) {
  return <Tag color={statusColor[status] || 'default'}>{status}</Tag>;
}

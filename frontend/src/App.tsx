import { BrowserRouter, Routes, Route, Link, useLocation } from 'react-router-dom';
import { Layout, Menu } from 'antd';
import {
  DatabaseOutlined,
  TableOutlined,
  MonitorOutlined,
  SendOutlined,
} from '@ant-design/icons';
import DataSourcePage from './pages/DataSourcePage';
import TableSelectorPage from './pages/TableSelectorPage';
import TaskMonitorPage from './pages/TaskMonitorPage';
import BatchJobPage from './pages/BatchJobPage';

const { Sider, Content } = Layout;

const menuItems = [
  { key: '/datasources', icon: <DatabaseOutlined />, label: <Link to="/datasources">数据源管理</Link> },
  { key: '/table-selector', icon: <TableOutlined />, label: <Link to="/table-selector">表选择 & AI 分析</Link> },
  { key: '/tasks', icon: <MonitorOutlined />, label: <Link to="/tasks">任务监控</Link> },
  { key: '/batch-job', icon: <SendOutlined />, label: <Link to="/batch-job">批量任务</Link> },
];

function AppLayout() {
  const location = useLocation();
  return (
    <Layout style={{ minHeight: '100vh' }}>
      <Sider theme="light">
        <div style={{ padding: '16px', fontSize: '16px', fontWeight: 'bold', borderBottom: '1px solid #f0f0f0' }}>
          数据集成平台
        </div>
        <Menu mode="inline" selectedKeys={[location.pathname]} items={menuItems} />
      </Sider>
      <Content style={{ padding: '24px', background: '#f5f5f5' }}>
        <Routes>
          <Route path="/datasources" element={<DataSourcePage />} />
          <Route path="/table-selector" element={<TableSelectorPage />} />
          <Route path="/tasks" element={<TaskMonitorPage />} />
          <Route path="/batch-job" element={<BatchJobPage />} />
          <Route path="*" element={<DataSourcePage />} />
        </Routes>
      </Content>
    </Layout>
  );
}

export default function App() {
  return (
    <BrowserRouter>
      <AppLayout />
    </BrowserRouter>
  );
}

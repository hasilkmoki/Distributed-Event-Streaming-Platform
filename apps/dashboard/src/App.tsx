import { BrowserRouter, Navigate, Route, Routes } from 'react-router-dom';
import { Layout } from './components/Layout.js';
import { SocketProvider } from './context/SocketContext.js';
import { ConsumerGroupsPage } from './pages/ConsumerGroupsPage.js';
import { ConsumersPage } from './pages/ConsumersPage.js';
import { DashboardPage } from './pages/DashboardPage.js';
import { DlqPage } from './pages/DlqPage.js';
import { RetryQueuePage } from './pages/RetryQueuePage.js';
import { SystemHealthPage } from './pages/SystemHealthPage.js';
import { TopicsPage } from './pages/TopicsPage.js';

export function App() {
  return (
    <SocketProvider maxEvents={100}>
      <BrowserRouter>
        <Routes>
          <Route element={<Layout />}>
            <Route index element={<DashboardPage />} />
            <Route path="topics" element={<TopicsPage />} />
            <Route path="consumer-groups" element={<ConsumerGroupsPage />} />
            <Route path="consumers" element={<ConsumersPage />} />
            <Route path="retry-queue" element={<RetryQueuePage />} />
            <Route path="dead-letter-queue" element={<DlqPage />} />
            <Route path="system-health" element={<SystemHealthPage />} />
            <Route path="*" element={<Navigate to="/" replace />} />
          </Route>
        </Routes>
      </BrowserRouter>
    </SocketProvider>
  );
}

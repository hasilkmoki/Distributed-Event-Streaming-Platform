import { NavLink, Outlet } from 'react-router-dom';
import { useSocket } from '../hooks/useSocket.js';

const navItems = [
  { to: '/', label: 'Dashboard' },
  { to: '/topics', label: 'Topics' },
  { to: '/consumer-groups', label: 'Consumer Groups' },
  { to: '/consumers', label: 'Consumers' },
  { to: '/retry-queue', label: 'Retry Queue' },
  { to: '/dead-letter-queue', label: 'Dead Letter Queue' },
  { to: '/system-health', label: 'System Health' },
];

export function Layout() {
  const { connected } = useSocket();

  return (
    <div className="min-h-screen lg:flex">
      <aside className="border-b border-surface-border bg-surface-raised/70 lg:min-h-screen lg:w-72 lg:border-b-0 lg:border-r">
        <div className="border-b border-surface-border px-6 py-5">
          <p className="text-xs font-semibold uppercase tracking-[0.2em] text-sky-300">StreamForge</p>
          <h1 className="mt-1 text-xl font-semibold text-white">Operations Dashboard</h1>
          <p className="mt-2 flex items-center gap-2 text-xs text-slate-400">
            <span
              className={`h-2 w-2 rounded-full ${connected ? 'bg-emerald-400 animate-pulse' : 'bg-slate-500'}`}
            />
            WebSocket {connected ? 'live' : 'offline'}
          </p>
        </div>
        <nav className="flex gap-2 overflow-x-auto px-4 py-4 lg:flex-col lg:overflow-visible">
          {navItems.map((item) => (
            <NavLink
              key={item.to}
              to={item.to}
              end={item.to === '/'}
              className={({ isActive }) =>
                `whitespace-nowrap rounded-lg px-4 py-2.5 text-sm font-medium transition ${
                  isActive
                    ? 'bg-sky-500/15 text-sky-200 ring-1 ring-sky-500/30'
                    : 'text-slate-300 hover:bg-slate-800/70 hover:text-white'
                }`
              }
            >
              {item.label}
            </NavLink>
          ))}
        </nav>
      </aside>
      <main className="flex-1 px-4 py-6 md:px-8">
        <Outlet />
      </main>
    </div>
  );
}

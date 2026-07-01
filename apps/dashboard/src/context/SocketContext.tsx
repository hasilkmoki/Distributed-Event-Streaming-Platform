import { createContext, useContext, useEffect, useMemo, useRef, useState, type ReactNode } from 'react';
import { io, type Socket } from 'socket.io-client';
import { getWebSocketUrl } from '../api/client.js';
import type { LiveStreamEvent, PlatformMetrics, SystemStatus } from '../types/index.js';

interface SocketContextValue {
  connected: boolean;
  metrics: PlatformMetrics | null;
  status: SystemStatus | null;
  events: LiveStreamEvent[];
}

const SocketContext = createContext<SocketContextValue>({
  connected: false,
  metrics: null,
  status: null,
  events: [],
});

export function SocketProvider({ children, maxEvents = 100 }: { children: ReactNode; maxEvents?: number }) {
  const [connected, setConnected] = useState(false);
  const [metrics, setMetrics] = useState<PlatformMetrics | null>(null);
  const [status, setStatus] = useState<SystemStatus | null>(null);
  const [events, setEvents] = useState<LiveStreamEvent[]>([]);
  const socketRef = useRef<Socket | null>(null);

  useEffect(() => {
    const socket = io(getWebSocketUrl(), {
      path: '/socket.io',
      transports: ['websocket', 'polling'],
    });
    socketRef.current = socket;

    socket.on('connect', () => setConnected(true));
    socket.on('disconnect', () => setConnected(false));

    socket.on('live:event', (event: LiveStreamEvent) => {
      if (event.type === 'MetricsUpdate') {
        const payload = event.payload as {
          metrics?: PlatformMetrics;
          status?: SystemStatus;
        };
        if (payload.metrics) setMetrics(payload.metrics);
        if (payload.status) setStatus(payload.status);
      }

      if (event.type === 'HealthUpdate') {
        const payload = event.payload as { status?: SystemStatus };
        if (payload.status) setStatus(payload.status);
      }

      setEvents((current) => [event, ...current].slice(0, maxEvents));
    });

    return () => {
      socket.disconnect();
      socketRef.current = null;
    };
  }, [maxEvents]);

  const value = useMemo(
    () => ({ connected, metrics, status, events }),
    [connected, metrics, status, events],
  );

  return <SocketContext.Provider value={value}>{children}</SocketContext.Provider>;
}

export function useSocketContext(): SocketContextValue {
  return useContext(SocketContext);
}

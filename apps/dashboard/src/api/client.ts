import type {
  ApiEnvelope,
  ApiError,
  ConsumerGroupMetric,
  DlqMessage,
  HealthCheck,
  PlatformMetrics,
  SystemStatus,
  TopicListItem,
  TopicMetric,
} from '../types/index.js';

const API_BASE = import.meta.env.VITE_API_URL ?? 'http://localhost:8080';

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, {
    headers: {
      Accept: 'application/json',
      ...(init?.body ? { 'Content-Type': 'application/json' } : {}),
      ...init?.headers,
    },
    ...init,
  });

  const payload = (await response.json()) as T | ApiError;

  if (!response.ok) {
    const errorPayload = payload as ApiError;
    throw new Error(errorPayload.error?.message ?? `Request failed (${response.status})`);
  }

  return payload as T;
}

export async function fetchMetrics(): Promise<PlatformMetrics> {
  const envelope = await request<ApiEnvelope<PlatformMetrics>>('/metrics');
  return envelope.data;
}

export async function fetchSystemStatus(): Promise<SystemStatus> {
  const envelope = await request<ApiEnvelope<SystemStatus>>('/system/status');
  return envelope.data;
}

export async function fetchHealth(): Promise<HealthCheck> {
  return request<HealthCheck>('/health');
}

export async function fetchTopicMetrics(): Promise<TopicMetric[]> {
  const envelope = await request<ApiEnvelope<{ topics: TopicMetric[] }>>('/topics/metrics');
  return envelope.data.topics;
}

export async function fetchConsumerMetrics(): Promise<ConsumerGroupMetric[]> {
  const envelope = await request<ApiEnvelope<{ groups: ConsumerGroupMetric[] }>>('/consumers/metrics');
  return envelope.data.groups;
}

export async function fetchTopics(): Promise<TopicListItem[]> {
  const envelope = await request<ApiEnvelope<{ topics: TopicListItem[] }>>('/api/v1/topics?limit=100');
  return envelope.data.topics;
}

export async function fetchDlqMessages(limit = 50): Promise<DlqMessage[]> {
  const envelope = await request<ApiEnvelope<{ messages: DlqMessage[] }>>(
    `/api/v1/dlq?limit=${limit}&status=pending`,
  );
  return envelope.data.messages;
}

export function getApiBaseUrl(): string {
  return API_BASE;
}

export function getWebSocketUrl(): string {
  return import.meta.env.VITE_WS_URL ?? API_BASE;
}

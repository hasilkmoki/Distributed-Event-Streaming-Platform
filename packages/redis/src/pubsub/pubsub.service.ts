import type {
  MessagePublishedEvent,
  OffsetCommittedEvent,
  TopicMessageEvent,
} from '@streamforge/core';
import { REDIS_CHANNELS, REDIS_KEYS, REDIS_CACHE_TTL } from '@streamforge/core';
import type { Logger } from '@streamforge/logging';
import type Redis from 'ioredis';
import { wrapRedisError } from '../errors/redis.errors.js';

export type TopicMessageHandler = (event: TopicMessageEvent) => void | Promise<void>;

export interface DeliverMessageInput {
  topic: string;
  topicId: string;
  partitionId: string;
  partitionIndex: number;
  offset: bigint;
  messageId: bigint;
  key: string | null;
  payload: Record<string, unknown>;
  headers: Record<string, unknown>;
  contentType: string;
  correlationId: string | null;
  ingestedAt: Date;
}

const DEFAULT_BUFFER_MAX_LENGTH = 10_000;

export class PubSubService {
  private readonly subscriptions = new Map<string, Set<TopicMessageHandler>>();

  constructor(
    private readonly commandClient: Redis,
    private readonly subscriberClient: Redis,
    private readonly logger: Logger,
  ) {
    this.subscriberClient.on('message', (channel, message) => {
      void this.dispatchMessage(channel, message);
    });
  }

  async deliverMessage(input: DeliverMessageInput): Promise<TopicMessageEvent> {
    const event = this.buildTopicMessageEvent(input);

    await Promise.all([
      this.publishToTopicChannel(event),
      this.pushToDeliveryBuffer(event),
    ]);

    return event;
  }

  async publishMessagePublished(event: MessagePublishedEvent): Promise<void> {
    await this.publishJson(REDIS_CHANNELS.MESSAGE_PUBLISHED, event);
  }

  async publishOffsetCommitted(event: OffsetCommittedEvent): Promise<void> {
    await this.publishJson(REDIS_CHANNELS.OFFSET_COMMITTED, event);
  }

  async subscribeToTopic(topic: string, handler: TopicMessageHandler): Promise<() => Promise<void>> {
    const channel = REDIS_CHANNELS.topicMessage(topic);
    let handlers = this.subscriptions.get(channel);

    if (!handlers) {
      handlers = new Set();
      this.subscriptions.set(channel, handlers);
      await this.subscriberClient.subscribe(channel);
      this.logger.info({ topic, channel }, 'Subscribed to topic Redis channel');
    }

    handlers.add(handler);

    return async () => {
      handlers?.delete(handler);
      if (handlers && handlers.size === 0) {
        this.subscriptions.delete(channel);
        await this.subscriberClient.unsubscribe(channel);
        this.logger.info({ topic, channel }, 'Unsubscribed from topic Redis channel');
      }
    };
  }

  async registerTopicSubscriber(topic: string, memberId: string, ttlSeconds = 300): Promise<void> {
    const key = REDIS_KEYS.topicSubscribers(topic);
    await this.commandClient.sadd(key, memberId);
    await this.commandClient.expire(key, ttlSeconds);
  }

  async popDeliveryBuffer(
    topic: string,
    partitionIndex: number,
    maxCount: number,
  ): Promise<TopicMessageEvent[]> {
    const key = REDIS_KEYS.messageBuffer(topic, partitionIndex);
    const results: TopicMessageEvent[] = [];

    for (let index = 0; index < maxCount; index++) {
      const raw = await this.commandClient.rpop(key);
      if (!raw) break;
      try {
        results.push(JSON.parse(raw) as TopicMessageEvent);
      } catch (error) {
        this.logger.warn({ err: error, topic, partitionIndex }, 'Invalid message in delivery buffer');
      }
    }

    return results;
  }

  private buildTopicMessageEvent(input: DeliverMessageInput): TopicMessageEvent {
    return {
      type: 'TopicMessage',
      topic: input.topic,
      topicId: input.topicId,
      partitionId: input.partitionId,
      partitionIndex: input.partitionIndex,
      offset: input.offset.toString(),
      messageId: input.messageId.toString(),
      key: input.key,
      payload: input.payload,
      headers: input.headers,
      contentType: input.contentType,
      correlationId: input.correlationId,
      ingestedAt: input.ingestedAt.toISOString(),
    };
  }

  private async publishToTopicChannel(event: TopicMessageEvent): Promise<void> {
    await this.publishJson(REDIS_CHANNELS.topicMessage(event.topic), event);
  }

  private async pushToDeliveryBuffer(
    event: TopicMessageEvent,
    maxLength = DEFAULT_BUFFER_MAX_LENGTH,
  ): Promise<void> {
    const key = REDIS_KEYS.messageBuffer(event.topic, event.partitionIndex);
    const payload = JSON.stringify(event);

    await this.commandClient
      .multi()
      .lpush(key, payload)
      .ltrim(key, 0, maxLength - 1)
      .expire(key, REDIS_CACHE_TTL.MESSAGE_BUFFER_SECONDS)
      .exec();
  }

  private async publishJson(channel: string, payload: unknown): Promise<void> {
    try {
      await this.commandClient.publish(channel, JSON.stringify(payload));
    } catch (error) {
      throw wrapRedisError(error, `Failed to publish to channel ${channel}`);
    }
  }

  private async dispatchMessage(channel: string, raw: string): Promise<void> {
    const handlers = this.subscriptions.get(channel);
    if (!handlers || handlers.size === 0) return;

    try {
      const event = JSON.parse(raw) as TopicMessageEvent;
      await Promise.all([...handlers].map((handler) => handler(event)));
    } catch (error) {
      this.logger.warn({ err: error, channel }, 'Failed to dispatch pub/sub message');
    }
  }
}

/** @deprecated Use PubSubService.publishMessagePublished */
export class MetricsPubSubRepository {
  constructor(private readonly pubSubService: PubSubService) {}

  async publishMessagePublished(event: MessagePublishedEvent): Promise<void> {
    await this.pubSubService.publishMessagePublished(event);
  }

  async publishOffsetCommitted(event: OffsetCommittedEvent): Promise<void> {
    await this.pubSubService.publishOffsetCommitted(event);
  }
}

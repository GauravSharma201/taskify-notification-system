import logger from '../utils/logger';
import redisClient from '../config/redis';

// Each pipeline stage keeps its own keys, so finishing one stage never makes
// the next stage treat the same event as a duplicate.
export enum IdempotencyScope {
  NotifIngest = 'notif_ingest',
  EmailSend = 'email_send',
  PushSend = 'push_send'
}

class IdempotencyStoreService {
  private static KEY_PREFIX = 'idempotency';
  private static IN_PROGRESS_TTL_SECONDS = 5 * 60; // expires if a worker crashes mid-processing
  private static DONE_TTL_SECONDS = 60 * 60; // 1 hour (tune per need)

  private static key(scope: IdempotencyScope, eventId: string) {
    return `${this.KEY_PREFIX}:${scope}:${eventId}`;
  }

  /**
   * Atomically claims an event for processing. Returns true only for the first
   * caller; false means the event is done or another worker is processing it.
   * Throws if Redis is unavailable (fail closed).
   */
  static async claim(
    scope: IdempotencyScope,
    eventId: string
  ): Promise<boolean> {
    try {
      const result = await redisClient.set(
        this.key(scope, eventId),
        'processing',
        { NX: true, EX: this.IN_PROGRESS_TTL_SECONDS }
      );
      return result === 'OK';
    } catch (error) {
      logger.error(
        'Idempotency store unavailable, refusing to claim event',
        error instanceof Error ? error.message : error
      );
      throw error;
    }
  }

  /**
   * Marks a claimed event as done so redeliveries are skipped. Logs instead of
   * throwing: the work has already succeeded, so the message should still be acked.
   */
  static async markDone(scope: IdempotencyScope, eventId: string) {
    try {
      await redisClient.set(this.key(scope, eventId), 'done', {
        EX: this.DONE_TTL_SECONDS
      });
    } catch (error) {
      logger.error(
        'Idempotency store: failed to mark event as done',
        { eventId, scope, error: error instanceof Error ? error.message : error }
      );
    }
  }

  /**
   * Releases a claim after a failure so a retry can process the event again.
   * Logs instead of throwing: the claim expires on its own after the in-progress TTL.
   */
  static async release(scope: IdempotencyScope, eventId: string) {
    try {
      await redisClient.del(this.key(scope, eventId));
    } catch (error) {
      logger.error(
        'Idempotency store: failed to release event claim',
        { eventId, scope, error: error instanceof Error ? error.message : error }
      );
    }
  }
}

export default IdempotencyStoreService;

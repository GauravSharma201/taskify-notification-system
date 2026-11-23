# Email worker: why it can't recover after pausing

This document explains two bugs in the email worker. Both have the same effect: **once the worker stops sending emails, it never starts again on its own.** For each bug you'll find the background you need, the faulty code, a step-by-step walkthrough of what goes wrong, and a proposed fix.

| # | Bug | Where | Effect |
|---|---|---|---|
| 1 | Pausing is permanent | [emailWorker.ts](../infrastructure/rabbitMQ/workers/emailWorker.ts) | After a Gmail outage or a quota pause, the worker stays stopped until the process restarts. The message it was handling stays stuck. |
| 2 | The daily limit counts forever | [sendEmailService.ts](mail/sendEmailService.ts), [rateLimiter.ts](mail/rateLimiter.ts) | After 500 emails *in total* (not per day), the worker refuses to send anything ever again. |

The two bugs make each other worse. Even with bug 1 fixed, the worker would resume at midnight, find the counter still at 500, and pause again straight away.

---

## Background: the concepts you need

### How the worker gets messages from RabbitMQ

The email worker is a **consumer**. It subscribes to the queue `email_delivery_queue`, and RabbitMQ pushes messages to it one at a time.

```
backend ──► notif_queue ──► ingest consumer ──► email_delivery_queue ──► email worker ──► Gmail
```

Each message the worker receives must be **settled**: the worker has to tell RabbitMQ what happened to it. There are three ways to do that:

| Call | Meaning | What RabbitMQ does |
|---|---|---|
| `channel.ack(msg)` | "Done, delete it." | Removes the message from the queue. |
| `channel.nack(msg, false, true)` | "I couldn't handle it, put it back." | Puts the message back in the queue for another try. |
| `channel.reject(msg, false)` / `channel.nack(msg, false, false)` | "Throw it away." | Removes it, or sends it to a dead-letter exchange if the queue has one. |

Until one of these calls happens, the message is **unacked**. RabbitMQ keeps it reserved for this worker and won't give it to anyone else. An unacked message is only returned to the queue when the **channel or connection closes**, which in practice means when the process stops.

### Prefetch

The worker calls `this.channel.prefetch(1)`. That means: *"Give me at most 1 unacked message at a time."* The worker gets the next message only after it settles the current one.

### Cancelling a consumer

`consumer.cancel()` tells RabbitMQ: *"Stop sending me new messages."* It does **not** return messages the worker already holds. Those stay unacked.

### The worker's status

`EmailConusmer` tracks what it's doing in `this.status`:

```ts
// emailWorker.ts
enum WorkerStatus {
  IDLE = 'idle',               // not consuming
  IN_PROGRESS = 'in-progress', // currently starting up
  CONSUMING = 'consuming'      // receiving messages
}
```

### Redis keys and TTL

Redis stores keys with values. A key can have a **TTL** (time to live), after which Redis deletes it on its own. A key created with `INCR` has **no TTL**: it lives forever unless something deletes it or sets an expiry.

---

## Bug 1: Pausing is permanent

### When the worker pauses

`EmailService.send()` returns the outcome `PauseConsuming` in two situations:

- **Gmail is unreachable**, or the login fails (scope `GLOBAL`). The worker should stop and check Gmail's health every so often.
- **The daily quota is used up** (`payload === -1`). The worker should stop until midnight UTC.

Pausing is the right idea: there's no point pulling messages off the queue if none of them can be sent. The problem is in how the worker pauses and how it resumes.

### The code

```ts
// emailWorker.ts — inside handleMsg()
case ConsumeOutcome.PauseConsuming:
  if (
    this.status === WorkerStatus.IDLE ||
    this.status === WorkerStatus.IN_PROGRESS
  ) {
    return;                                   // ⚠️ (A) message never settled
  }
  await this.consumer.cancel({
    channelName: ChannelNames.EmailNotificationConsumer
  });
  // message stays nack, rabbitmq will re queue it.   ⚠️ (B) this comment is wrong
  this.status = WorkerStatus.IDLE;

  if (consumeRes.payload === -1) {
    const nextMidnight = getNextUtcMidnight();
    setTimeout(                               // ⚠️ (C) timer is never tracked
      () => this.scheduleResume('QUOTA_RESET'),
      nextMidnight.getTime() - Date.now()
    );
  } else {
    this.scheduleHealthPolling();
  }
  break;
```

```ts
// emailWorker.ts
private scheduleResume(reason: string) {
  this.status = WorkerStatus.IN_PROGRESS;     // ⚠️ (D) sets the status...
  logger.info(`Resuming email consumer: ${reason}`);
  this.consume().catch((err) => { logger.error('Resume failed:', err); });
}

async consume(): Promise<void> {
  if (
    this.status === WorkerStatus.IN_PROGRESS || // ⚠️ (D) ...that makes consume() quit
    this.status === WorkerStatus.CONSUMING
  ) {
    return;
  }
  // ... set up the channel and start consuming ...
}
```

### Problem 1a: the current message is never settled

At **(B)**, the comment says RabbitMQ will requeue the message. It won't. Nothing in this branch calls `ack`, `nack` or `reject`, and `cancel()` doesn't return held messages (see [Cancelling a consumer](#cancelling-a-consumer)).

What happens to that message, step by step:

1. The worker receives email **M1** and tries to send it. Gmail is down.
2. `send()` returns `PauseConsuming`.
3. The worker cancels its subscription. M1 is still **unacked**, reserved for this worker.
4. In the RabbitMQ management UI, `email_delivery_queue` shows **Unacked: 1** and stays that way.
5. M1 goes back into the queue only when the process stops. Until then, that user doesn't get their email.

The early `return` at **(A)** has the same problem: it leaves the message unsettled too.

### Problem 1b: the resume never happens

At **(D)**, `scheduleResume()` sets the status to `IN_PROGRESS` and then calls `consume()`. The first thing `consume()` does is check whether the status is `IN_PROGRESS`, and if so, return immediately. So the resume always gives up before doing anything.

Timeline:

| Time | Event | `status` |
|---|---|---|
| 10:00 | Worker starts, `consume()` runs | `IN_PROGRESS` → `CONSUMING` |
| 10:05 | Gmail goes down, worker pauses | `IDLE` |
| 10:06 | Health check passes, `scheduleResume()` runs | `IN_PROGRESS` |
| 10:06 | `consume()` sees `IN_PROGRESS` and returns | `IN_PROGRESS` (forever) |
| … | Emails pile up in `email_delivery_queue` | |

The log even says `Resuming email consumer: HEALTH_RESTORED`, which makes it look as if everything recovered when it didn't.

### Smaller issues in the same code

- **(C)** The midnight `setTimeout` isn't added to `this.timers`, so `close()` can't clear it during shutdown.
- `scheduleHealthPolling(60000)` calls `poll(initialDelayMs)` straight away. The first health check therefore runs immediately rather than after 60 seconds.
- `IDLE` is used both for "never started" and for "paused on purpose". A separate `PAUSED` status makes the code easier to follow.

### The fix

Three changes:

1. **Add a `PAUSED` status**, so "paused on purpose" is distinguishable from "never started".
2. **Put the message back:** cancel the subscription first, then `nack` the message with `requeue = true`. The order matters. If you `nack` before cancelling, RabbitMQ delivers the same message straight back to this worker, which fails again, in a tight loop.
3. **Let `consume()` own the status.** `scheduleResume()` should only call `consume()`, not change the status itself.

```ts
enum WorkerStatus {
  IDLE = 'idle',
  IN_PROGRESS = 'in-progress',
  CONSUMING = 'consuming',
  PAUSED = 'paused'                 // new: stopped on purpose, waiting to resume
}
```

```ts
// inside handleMsg()
case ConsumeOutcome.PauseConsuming:
  // 1. Stop new deliveries (does nothing if another message already paused us).
  await this.pause(consumeRes.payload === -1 ? 'QUOTA_EXCEEDED' : 'SERVICE_DOWN');
  // 2. Return this message to the queue. Safe now: no consumer is subscribed,
  //    so RabbitMQ keeps it until the worker resumes.
  channel.nack(rawMsg, false, true);
  break;
```

```ts
private async pause(reason: 'QUOTA_EXCEEDED' | 'SERVICE_DOWN') {
  if (this.status !== WorkerStatus.CONSUMING) return; // already pausing or paused

  this.status = WorkerStatus.PAUSED;
  await this.consumer.cancel({
    channelName: ChannelNames.EmailNotificationConsumer
  });
  logger.warn('email worker paused', { reason });

  if (reason === 'QUOTA_EXCEEDED') {
    const delay = getNextUtcMidnight().getTime() - Date.now();
    this.timers.push(setTimeout(() => this.scheduleResume('QUOTA_RESET'), delay));
  } else {
    this.scheduleHealthPolling();
  }
}

private scheduleResume(reason: string) {
  logger.info(`Resuming email consumer: ${reason}`);
  // Don't touch this.status here: consume() sets IN_PROGRESS → CONSUMING itself.
  this.consume().catch((err) => logger.error('Resume failed:', err));
}
```

`consume()` keeps its current check. It blocks only `IN_PROGRESS` and `CONSUMING`, so a worker in `PAUSED` can now start again:

```ts
async consume(): Promise<void> {
  if (
    this.status === WorkerStatus.IN_PROGRESS ||
    this.status === WorkerStatus.CONSUMING
  ) {
    return; // PAUSED and IDLE get through
  }
  // ...unchanged
}
```

New state flow:

```
IDLE ──consume()──► IN_PROGRESS ──► CONSUMING ──PauseConsuming──► PAUSED
                         ▲                                           │
                         └──── scheduleResume() (midnight / healthy) ┘
```

If `cancel()` throws, the `catch` block at the end of `handleMsg()` still sends the message to `email_dlq`, as it does today.

### How to see the bug for yourself

1. Set `MAX_DAILY_LIMIT=1` in `.env` and start the email worker.
2. Create two users in the backend.
3. The first email sends. The second triggers `PauseConsuming`.
4. In the RabbitMQ management UI (`http://localhost:15672`), `email_delivery_queue` shows **Unacked: 1**.
5. Even if you reset the counter (see bug 2), the worker never picks up the email again until you restart it.

---

## Bug 2: The daily limit counts forever

### How the daily limit works

Gmail lets a personal account send to about 500 recipients a day. To stay under that, the worker counts its sends in Redis and stops once the count reaches `MAX_DAILY_LIMIT`.

Two pieces of code share one Redis key, `email:gmail:daily_count`:

**The check, before sending** ([rateLimiter.ts](mail/rateLimiter.ts)). A Lua script runs inside Redis:

```lua
local daily_count = tonumber(redis.call('GET', KEYS[2]) or 0)  -- KEYS[2] = 'email:gmail:daily_count'

if daily_count >= tonumber(ARGV[3]) then  -- ARGV[3] = MAX_DAILY_LIMIT
    return -1                              -- "daily limit reached"
end
```

**The increment, after a successful send** ([sendEmailService.ts:43](mail/sendEmailService.ts#L43)):

```ts
case 'SUCCESS': {
  const key = `${rateLimitKey}:daily_count`;  // 'email:gmail:daily_count'
  redisClient.incr(key);                      // ⚠️ no expiry, and not awaited
  return { payload: result, outcome: ConsumeOutcome.Ack };
}
```

### The problem

`INCR` creates the key the first time with no TTL (see [Redis keys and TTL](#redis-keys-and-ttl)). Nothing ever deletes it or sets an expiry. The Lua script even has a comment about it that was never acted on:

```lua
-- Optional: Set daily counter to expire at the end of the day
-- (Or handle expiration via your Node.js initialization)
```

So the "daily" count is really a lifetime count:

| Day | Emails sent that day | `email:gmail:daily_count` | Worker |
|---|---|---|---|
| Mon | 200 | 200 | sending |
| Tue | 200 | 400 | sending |
| Wed | 100 | **500** | pauses until midnight |
| Thu 00:00 | 0 | 500 (never reset) | resumes, checks 500 ≥ 500, pauses again |
| every day after | 0 | 500 | paused forever |

You can confirm this in Redis:

```bash
redis-cli GET email:gmail:daily_count   # e.g. "500"
redis-cli TTL email:gmail:daily_count   # -1  → the key never expires
```

Two smaller problems on the same lines:

- `redisClient.incr(key)` isn't `await`ed. If Redis fails at that moment, the error becomes an unhandled promise rejection and the count is silently missed.
- The key name is built in two places (`rateLimiter.ts` and `sendEmailService.ts`). If one changes and the other doesn't, the check and the counter drift apart.

### The fix

Use **one key per UTC day**, and give it an expiry:

```
email:gmail:daily_count:2026-11-23
email:gmail:daily_count:2026-11-24   ← a new day starts at 0 on its own
```

A new date means a new key, so the count starts at 0 each day without any reset job. The expiry just cleans up old keys.

**1. One helper that builds the key**, used by both files:

```ts
// utils/helper.ts
export function utcDateStamp(date = new Date()): string {
  return date.toISOString().slice(0, 10); // '2026-11-23'
}

export function dailyCountKey(providerKey: string): string {
  return `${providerKey}:daily_count:${utcDateStamp()}`;
}
```

**2. The rate limiter reads today's key:**

```ts
// rateLimiter.ts — in tryAcquire(key)
keys: [`${key}:last_processed`, dailyCountKey(key)],
```

**3. The email service increments today's key, sets an expiry, and waits for both:**

```ts
// sendEmailService.ts
private async incrementDailyCount(rateLimitKey: string) {
  const key = dailyCountKey(rateLimitKey);
  try {
    await redisClient
      .multi()
      .incr(key)
      .expire(key, 2 * 24 * 60 * 60) // 48h: old days clean themselves up
      .exec();
  } catch (error) {
    // The email was already sent, so don't fail the message.
    logger.error('failed to increment daily email count', { key, error });
  }
}

// in send():
case 'SUCCESS':
  await this.incrementDailyCount(rateLimitKey);
  return { payload: result, outcome: ConsumeOutcome.Ack };

case 'PARTIAL_FAILURE':
  await this.incrementDailyCount(rateLimitKey);
  return { payload: result, outcome: ConsumeOutcome.REJECT };
```

`multi()` sends `INCR` and `EXPIRE` together as one transaction, so a key can't end up incremented but without an expiry.

**4. Clean up the old key** once, after deploying:

```bash
redis-cli DEL email:gmail:daily_count
```

### Good to know

- **Gmail's limit is a rolling 24 hours, not midnight to midnight.** If you send 500 emails at 23:00 UTC and more at 00:10, our counter has reset but Gmail's hasn't. Gmail then answers with SMTP 454, which the classifier already maps to `DAILY_LIMIT_REACHED`, so the worker still pauses correctly. The counter is a first line of defence, not an exact copy of Gmail's limit.
- **The count can go slightly over the limit with several workers.** The check happens before sending and the increment after, so two workers can both pass the check at 499. With a limit of 500 against Gmail's ~500, set `MAX_DAILY_LIMIT` a little lower (say 480) if you run more than one worker.

---

## Summary

| | Bug 1: pausing is permanent | Bug 2: daily limit counts forever |
|---|---|---|
| Symptom | Worker stops after a Gmail problem and never starts again. One message stays "Unacked". | After 500 emails in total, the worker never sends again. |
| Root cause | `scheduleResume()` sets `IN_PROGRESS`, which makes `consume()` return. The pause path never settles the message. | `INCR` on a key with no TTL. |
| Fix | Add `PAUSED`, cancel then `nack(requeue)`, let `consume()` own the status. | One key per UTC day, `INCR` + `EXPIRE` in a transaction, awaited. |
| Files | `emailWorker.ts` | `rateLimiter.ts`, `sendEmailService.ts`, `utils/helper.ts` |

Neither bug blocks the first emails. They only show up after the first pause, or after the first 500 sends.

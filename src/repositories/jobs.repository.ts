export interface DestinationRecord {
  id: string;
  tenant_id: string;
  url: string;
  normalized_hostname: string;
  signing_secret_encrypted?: string;
  max_attempts: number;
  is_active: number;
}

export interface WebhookJobRecord {
  id: string;
  tenant_id: string;
  destination_id: string;
  event_id: string;
  event_type: string;
  payload_json: string;
  status: string;
  attempt_count: number;
  max_attempts: number;
  locked_at: string | null;
  lease_expires_at: string | null;
  lock_owner: string | null;
  lease_attempt_number?: number | null;
  last_http_status: number | null;
  last_error: string | null;
  queue_published_at: string | null;
  completed_at: string | null;
}

export interface CreateJobParams {
  id: string;
  tenantId: string;
  destinationId: string;
  eventId: string;
  eventType: string;
  payloadJson: string;
  maxAttempts?: number;
}

export class JobsRepository {
  constructor(private readonly db: D1Database) {}

  async findDestinationByTenantAndUrl(
    tenantId: string,
    url: string,
  ): Promise<DestinationRecord | null> {
    return this.db
      .prepare(
        `SELECT id, tenant_id, url, normalized_hostname, max_attempts, is_active
         FROM webhook_destinations
         WHERE tenant_id = ? AND url = ? AND is_active = 1
         LIMIT 1`,
      )
      .bind(tenantId, url)
      .first<DestinationRecord>();
  }

  async findJobByIdempotencyKey(
    tenantId: string,
    eventId: string,
    destinationId: string,
  ): Promise<WebhookJobRecord | null> {
    return this.db
      .prepare(
        `SELECT id, tenant_id, destination_id, event_id, status, queue_published_at
         FROM webhook_jobs
         WHERE tenant_id = ? AND event_id = ? AND destination_id = ?
         LIMIT 1`,
      )
      .bind(tenantId, eventId, destinationId)
      .first<WebhookJobRecord>();
  }

  async createJob(params: CreateJobParams): Promise<boolean> {
    const result = await this.db
      .prepare(
        `INSERT INTO webhook_jobs (
           id, tenant_id, destination_id, event_id, event_type,
           payload_json, status, attempt_count, max_attempts, queue_published_at
         )
         VALUES (?, ?, ?, ?, ?, ?, 'queued', 0, ?, NULL)
         ON CONFLICT (tenant_id, event_id, destination_id) DO NOTHING`,
      )
      .bind(
        params.id,
        params.tenantId,
        params.destinationId,
        params.eventId,
        params.eventType,
        params.payloadJson,
        params.maxAttempts ?? 4,
      )
      .run();

    return (result.meta?.changes ?? 0) > 0;
  }


  async markQueuePublished(jobId: string, publishedAt: string): Promise<void> {
    await this.db
      .prepare(
        `UPDATE webhook_jobs
         SET queue_published_at = ?, updated_at = ?
         WHERE id = ?`,
      )
      .bind(publishedAt, publishedAt, jobId)
      .run();
  }

  async findJobById(jobId: string): Promise<WebhookJobRecord | null> {
    return this.db
      .prepare(
        `SELECT id, tenant_id, destination_id, event_id, event_type, payload_json,
                status, attempt_count, max_attempts, locked_at, lease_expires_at,
                lock_owner, lease_attempt_number, last_http_status, last_error, queue_published_at, completed_at
         FROM webhook_jobs
         WHERE id = ?
         LIMIT 1`,
      )
      .bind(jobId)
      .first<WebhookJobRecord>();
  }

  async findDestinationByIdAndTenant(
    destinationId: string,
    tenantId: string,
  ): Promise<DestinationRecord | null> {
    return this.db
      .prepare(
        `SELECT id, tenant_id, url, normalized_hostname, signing_secret_encrypted, max_attempts, is_active
         FROM webhook_destinations
         WHERE id = ? AND tenant_id = ?
         LIMIT 1`,
      )
      .bind(destinationId, tenantId)
      .first<DestinationRecord>();
  }

  /**
   * Atomically claims an eligible job ('queued' or 'retrying') and creates
   * its corresponding 'claimed' delivery_attempts record in a single D1 batch.
   */
  async claimJobAndCreateAttempt(params: {
    jobId: string;
    attemptId: string;
    lockOwner: string;
    lockedAt: string;
    leaseExpiresAt: string;
  }): Promise<boolean> {
    const claimStmt = this.db
      .prepare(
        `UPDATE webhook_jobs
         SET status = 'processing',
             attempt_count = attempt_count + 1,
             locked_at = ?,
             lease_expires_at = ?,
             lock_owner = ?,
             updated_at = ?
         WHERE id = ?
           AND attempt_count < max_attempts
           AND (
             status = 'queued'
             OR (status = 'retrying' AND (next_retry_at IS NULL OR next_retry_at <= ?))
           )`,
      )
      .bind(
        params.lockedAt,
        params.leaseExpiresAt,
        params.lockOwner,
        params.lockedAt,
        params.jobId,
        params.lockedAt,
      );

    const attemptStmt = this.db
      .prepare(
        `INSERT INTO delivery_attempts (id, job_id, tenant_id, attempt_number, status)
         SELECT ?, id, tenant_id, attempt_count, 'claimed'
         FROM webhook_jobs
         WHERE id = ? AND status = 'processing' AND lock_owner = ?`,
      )
      .bind(params.attemptId, params.jobId, params.lockOwner);

    const [claimResult] = await this.db.batch([claimStmt, attemptStmt]);
    return (claimResult.meta?.changes ?? 0) > 0;
  }

  /**
   * Phase 1: Atomically acquires a processing lease without incrementing
   * attempt_count or creating a delivery_attempts record.
   */
  async acquireProcessingLease(params: {
    jobId: string;
    lockOwner: string;
    lockedAt: string;
    leaseExpiresAt: string;
  }): Promise<boolean> {
    const result = await this.db
      .prepare(
        `UPDATE webhook_jobs
         SET status = 'processing',
             locked_at = ?,
             lease_expires_at = ?,
             lock_owner = ?,
             lease_attempt_number = attempt_count + 1,
             updated_at = ?
         WHERE id = ?
           AND attempt_count < max_attempts
           AND (
             status = 'queued'
             OR (status = 'retrying' AND (next_retry_at IS NULL OR next_retry_at <= ?))
           )`,
      )
      .bind(
        params.lockedAt,
        params.leaseExpiresAt,
        params.lockOwner,
        params.lockedAt,
        params.jobId,
        params.lockedAt,
      )
      .run();

    return (result.meta?.changes ?? 0) > 0;
  }


  /**
   * Phase 2: Atomically inserts the 'claimed' delivery_attempts record first and
   * increments attempt_count only if the attempt record exists, conditional on
   * active, unexpired processing ownership and matching lease_attempt_number.
   */
  async createAttemptForLease(params: {
    jobId: string;
    attemptId: string;
    lockOwner: string;
    nowIso: string;
  }): Promise<boolean> {
    const insertAttemptStmt = this.db
      .prepare(
        `INSERT INTO delivery_attempts (id, job_id, tenant_id, attempt_number, status)
         SELECT ?, id, tenant_id, lease_attempt_number, 'claimed'
         FROM webhook_jobs
         WHERE id = ?
           AND status = 'processing'
           AND lock_owner = ?
           AND attempt_count < max_attempts
           AND lease_attempt_number = attempt_count + 1
           AND lease_expires_at > ?`,
      )
      .bind(params.attemptId, params.jobId, params.lockOwner, params.nowIso);

    const incrementStmt = this.db
      .prepare(
        `UPDATE webhook_jobs
         SET attempt_count = attempt_count + 1
         WHERE id = ?
           AND status = 'processing'
           AND lock_owner = ?
           AND attempt_count < max_attempts
           AND lease_attempt_number = attempt_count + 1
           AND lease_expires_at > ?
           AND EXISTS (
             SELECT 1 FROM delivery_attempts
             WHERE id = ? AND job_id = ? AND attempt_number = webhook_jobs.lease_attempt_number
           )`,
      )
      .bind(
        params.jobId,
        params.lockOwner,
        params.nowIso,
        params.attemptId,
        params.jobId,
      );

    const cleanupStmt = this.db
      .prepare(
        `DELETE FROM delivery_attempts
         WHERE id = ?
           AND job_id = ?
           AND status = 'claimed'
           AND NOT EXISTS (
             SELECT 1 FROM webhook_jobs
             WHERE id = ? AND attempt_count = delivery_attempts.attempt_number
           )`,
      )
      .bind(params.attemptId, params.jobId, params.jobId);

    const [insertResult, incResult] = await this.db.batch([
      insertAttemptStmt,
      incrementStmt,
      cleanupStmt,
    ]);
    return (insertResult.meta?.changes ?? 0) > 0 && (incResult.meta?.changes ?? 0) > 0;
  }

  async releaseRateLimitedLease(params: {
    jobId: string;
    lockOwner: string;
    nextRetryAt: string;
    updatedAt: string;
  }): Promise<boolean> {
    const result = await this.db
      .prepare(
        `UPDATE webhook_jobs
         SET status = 'retrying',
             next_retry_at = ?,
             locked_at = NULL,
             lease_expires_at = NULL,
             lock_owner = NULL,
             lease_attempt_number = NULL,
             updated_at = ?
         WHERE id = ? AND status = 'processing' AND lock_owner = ?`,
      )
      .bind(params.nextRetryAt, params.updatedAt, params.jobId, params.lockOwner)
      .run();

    return (result.meta?.changes ?? 0) > 0;
  }


  async releaseExpiredPhase1Lease(params: {
    jobId: string;
    expectedLockOwner: string;
    expectedLeaseAttemptNumber: number;
    nowIso: string;
  }): Promise<boolean> {
    const result = await this.db
      .prepare(
        `UPDATE webhook_jobs
         SET status = 'retrying',
             locked_at = NULL,
             lease_expires_at = NULL,
             lock_owner = NULL,
             lease_attempt_number = NULL,
             updated_at = ?
         WHERE id = ?
           AND status = 'processing'
           AND lock_owner = ?
           AND lease_attempt_number = ?
           AND lease_expires_at < ?`,
      )
      .bind(
        params.nowIso,
        params.jobId,
        params.expectedLockOwner,
        params.expectedLeaseAttemptNumber,
        params.nowIso,
      )
      .run();

    return (result.meta?.changes ?? 0) > 0;
  }


  async finalizeJobSuccess(params: {
    jobId: string;
    lockOwner: string;
    httpStatus: number;
    completedAt: string;
  }): Promise<boolean> {
    const result = await this.db
      .prepare(
        `UPDATE webhook_jobs
         SET status = 'success',
             last_http_status = ?,
             last_error = NULL,
             locked_at = NULL,
             lease_expires_at = NULL,
             lock_owner = NULL,
             lease_attempt_number = NULL,
             completed_at = ?,
             updated_at = ?
         WHERE id = ? AND status = 'processing' AND lock_owner = ?`,
      )
      .bind(
        params.httpStatus,
        params.completedAt,
        params.completedAt,
        params.jobId,
        params.lockOwner,
      )
      .run();

    return (result.meta?.changes ?? 0) > 0;
  }


  async finalizeJobFailure(params: {
    jobId: string;
    lockOwner: string;
    httpStatus: number | null;
    errorMessage: string;
    completedAt: string;
  }): Promise<boolean> {
    const result = await this.db
      .prepare(
        `UPDATE webhook_jobs
         SET status = 'failed',
             last_http_status = ?,
             last_error = ?,
             locked_at = NULL,
             lease_expires_at = NULL,
             lock_owner = NULL,
             lease_attempt_number = NULL,
             completed_at = ?,
             updated_at = ?
         WHERE id = ? AND status = 'processing' AND lock_owner = ?`,
      )
      .bind(
        params.httpStatus,
        params.errorMessage,
        params.completedAt,
        params.completedAt,
        params.jobId,
        params.lockOwner,
      )
      .run();

    return (result.meta?.changes ?? 0) > 0;
  }


  async finalizeJobRetrying(params: {
    jobId: string;
    lockOwner: string;
    httpStatus: number | null;
    errorMessage: string;
    nextRetryAt: string;
    updatedAt: string;
  }): Promise<boolean> {
    const result = await this.db
      .prepare(
        `UPDATE webhook_jobs
         SET status = 'retrying',
             last_http_status = ?,
             last_error = ?,
             next_retry_at = ?,
             locked_at = NULL,
             lease_expires_at = NULL,
             lock_owner = NULL,
             lease_attempt_number = NULL,
             updated_at = ?
         WHERE id = ? AND status = 'processing' AND lock_owner = ?`,
      )
      .bind(
        params.httpStatus,
        params.errorMessage,
        params.nextRetryAt,
        params.updatedAt,
        params.jobId,
        params.lockOwner,
      )
      .run();

    return (result.meta?.changes ?? 0) > 0;
  }


  async finalizeJobDeadLetter(params: {
    jobId: string;
    lockOwner: string;
    httpStatus: number | null;
    errorMessage: string;
    completedAt: string;
  }): Promise<boolean> {
    const result = await this.db
      .prepare(
        `UPDATE webhook_jobs
         SET status = 'dead_letter',
             last_http_status = ?,
             last_error = ?,
             locked_at = NULL,
             lease_expires_at = NULL,
             lock_owner = NULL,
             lease_attempt_number = NULL,
             dead_lettered_at = ?,
             completed_at = ?,
             updated_at = ?
         WHERE id = ? AND status = 'processing' AND lock_owner = ?`,
      )
      .bind(
        params.httpStatus,
        params.errorMessage,
        params.completedAt,
        params.completedAt,
        params.completedAt,
        params.jobId,
        params.lockOwner,
      )
      .run();

    return (result.meta?.changes ?? 0) > 0;
  }


  async findExpiredProcessingJobs(
    nowIso: string,
    limit = 50,
  ): Promise<WebhookJobRecord[]> {
    const result = await this.db
      .prepare(
        `SELECT id, tenant_id, destination_id, event_id, event_type, payload_json,
                status, attempt_count, max_attempts, locked_at, lease_expires_at,
                lock_owner, lease_attempt_number, last_http_status, last_error, queue_published_at, completed_at
         FROM webhook_jobs
         WHERE status = 'processing' AND lease_expires_at < ?
         ORDER BY lease_expires_at ASC
         LIMIT ?`,
      )
      .bind(nowIso, limit)
      .all<WebhookJobRecord>();

    return result.results ?? [];
  }

  /**
   * Atomically recovers an expired 'processing' job and its orphaned attempt
   * in a single D1 batch, conditional on status, lock_owner, and expired lease.
   */
  async recoverExpiredJobAndAttempt(params: {
    jobId: string;
    expectedLockOwner: string;
    expectedLeaseAttemptNumber: number;
    nowIso: string;
    nextStatus: 'retrying' | 'dead_letter';
    attemptId: string;
    attemptStatus: 'failed' | 'unknown';
    attemptError: string;
  }): Promise<boolean> {
    const deadLetteredAt = params.nextStatus === 'dead_letter' ? params.nowIso : null;
    const completedAt = params.nextStatus === 'dead_letter' ? params.nowIso : null;

    const updateJobStmt = this.db
      .prepare(
        `UPDATE webhook_jobs
         SET status = ?,
             locked_at = NULL,
             lease_expires_at = NULL,
             lock_owner = NULL,
             lease_attempt_number = NULL,
             dead_lettered_at = COALESCE(dead_lettered_at, ?),
             completed_at = COALESCE(completed_at, ?),
             updated_at = ?
         WHERE id = ?
           AND status = 'processing'
           AND lock_owner = ?
           AND lease_attempt_number = ?
           AND lease_expires_at < ?`,
      )
      .bind(
        params.nextStatus,
        deadLetteredAt,
        completedAt,
        params.nowIso,
        params.jobId,
        params.expectedLockOwner,
        params.expectedLeaseAttemptNumber,
        params.nowIso,
      );

    const updateAttemptStmt = this.db
      .prepare(
        `UPDATE delivery_attempts
         SET status = ?,
             error_message = ?,
             completed_at = ?
         WHERE id = ?
           AND job_id = ?
           AND status IN ('claimed', 'in_progress')
           AND EXISTS (
             SELECT 1 FROM webhook_jobs
             WHERE id = ? AND status = ? AND lock_owner IS NULL
           )`,
      )
      .bind(
        params.attemptStatus,
        params.attemptError,
        params.nowIso,
        params.attemptId,
        params.jobId,
        params.jobId,
        params.nextStatus,
      );

    const [jobResult] = await this.db.batch([updateJobStmt, updateAttemptStmt]);
    return (jobResult.meta?.changes ?? 0) > 0;
  }

  /**
   * Atomically claims a bounded batch of due 'retrying' jobs for queue scheduling
   * without changing status or incrementing attempt_count.
   */
  async claimDueRetriesForScheduling(params: {
    lockOwner: string;
    nowIso: string;
    leaseExpiresAt: string;
    limit?: number;
  }): Promise<WebhookJobRecord[]> {
    const limit = params.limit ?? 50;
    const result = await this.db
      .prepare(
        `UPDATE webhook_jobs
         SET locked_at = ?,
             lease_expires_at = ?,
             lock_owner = ?,
             updated_at = ?
         WHERE id IN (
           SELECT id
           FROM webhook_jobs
           WHERE status = 'retrying'
             AND (next_retry_at IS NULL OR next_retry_at <= ?)
             AND attempt_count < max_attempts
             AND (lease_expires_at IS NULL OR lease_expires_at < ?)
           ORDER BY next_retry_at ASC
           LIMIT ?
         )
         RETURNING id, tenant_id, destination_id, event_id, event_type, payload_json,
                   status, attempt_count, max_attempts, locked_at, lease_expires_at,
                   lock_owner, last_http_status, last_error, queue_published_at, completed_at`,
      )
      .bind(
        params.nowIso,
        params.leaseExpiresAt,
        params.lockOwner,
        params.nowIso,
        params.nowIso,
        params.nowIso,
        limit,
      )
      .all<WebhookJobRecord>();

    return result.results ?? [];
  }

  async markRetryScheduled(params: {
    jobId: string;
    lockOwner: string;
    publishedAt: string;
  }): Promise<boolean> {
    const result = await this.db
      .prepare(
        `UPDATE webhook_jobs
         SET queue_published_at = ?,
             locked_at = NULL,
             lease_expires_at = NULL,
             lock_owner = NULL,
             updated_at = ?
         WHERE id = ? AND status = 'retrying' AND lock_owner = ?`,
      )
      .bind(params.publishedAt, params.publishedAt, params.jobId, params.lockOwner)
      .run();

    return (result.meta?.changes ?? 0) > 0;
  }


  async releaseRetryScheduleLease(params: {
    jobId: string;
    lockOwner: string;
    updatedAt: string;
  }): Promise<boolean> {
    const result = await this.db
      .prepare(
        `UPDATE webhook_jobs
         SET locked_at = NULL,
             lease_expires_at = NULL,
             lock_owner = NULL,
             updated_at = ?
         WHERE id = ? AND status = 'retrying' AND lock_owner = ?`,
      )
      .bind(params.updatedAt, params.jobId, params.lockOwner)
      .run();

    return (result.meta?.changes ?? 0) > 0;
  }

  async finalizeExpiredJobFromCompletedAttempt(params: {
    jobId: string;
    expectedLockOwner: string;
    expectedLeaseAttemptNumber: number;
    nowIso: string;
    nextStatus: 'success' | 'failed' | 'retrying' | 'dead_letter';
    httpStatus: number | null;
    errorMessage: string | null;
    nextRetryAt: string | null;
  }): Promise<boolean> {
    const completedAt =
      params.nextStatus === 'success' ||
      params.nextStatus === 'failed' ||
      params.nextStatus === 'dead_letter'
        ? params.nowIso
        : null;
    const deadLetteredAt = params.nextStatus === 'dead_letter' ? params.nowIso : null;
    const nextRetryAt = params.nextStatus === 'retrying' ? params.nextRetryAt : null;

    const result = await this.db
      .prepare(
        `UPDATE webhook_jobs
         SET status = ?,
             last_http_status = ?,
             last_error = ?,
             next_retry_at = ?,
             locked_at = NULL,
             lease_expires_at = NULL,
             lock_owner = NULL,
             lease_attempt_number = NULL,
             dead_lettered_at = COALESCE(dead_lettered_at, ?),
             completed_at = COALESCE(completed_at, ?),
             updated_at = ?
         WHERE id = ?
           AND status = 'processing'
           AND lock_owner = ?
           AND lease_attempt_number = ?
           AND lease_expires_at < ?`,
      )
      .bind(
        params.nextStatus,
        params.httpStatus,
        params.errorMessage,
        nextRetryAt,
        deadLetteredAt,
        completedAt,
        params.nowIso,
        params.jobId,
        params.expectedLockOwner,
        params.expectedLeaseAttemptNumber,
        params.nowIso,
      )
      .run();

    return (result.meta?.changes ?? 0) > 0;
  }
}

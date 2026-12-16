export type AttemptStatus =
  | 'claimed'
  | 'in_progress'
  | 'success'
  | 'failed'
  | 'rate_limited'
  | 'timeout'
  | 'unknown';

export interface DeliveryAttemptRecord {
  id: string;
  job_id: string;
  tenant_id: string;
  attempt_number: number;
  status: AttemptStatus;
  http_status: number | null;
  error_message: string | null;
  started_at: string | null;
  completed_at: string | null;
}

export class AttemptsRepository {
  constructor(private readonly db: D1Database) {}

  async findLatestAttemptByJobId(jobId: string): Promise<DeliveryAttemptRecord | null> {
    return this.db
      .prepare(
        `SELECT id, job_id, tenant_id, attempt_number, status, http_status, error_message, started_at, completed_at
         FROM delivery_attempts
         WHERE job_id = ?
         ORDER BY attempt_number DESC
         LIMIT 1`,
      )
      .bind(jobId)
      .first<DeliveryAttemptRecord>();
  }

  async markInProgress(attemptId: string, startedAt: string): Promise<void> {
    await this.db
      .prepare(
        `UPDATE delivery_attempts
         SET status = 'in_progress', started_at = ?
         WHERE id = ?`,
      )
      .bind(startedAt, attemptId)
      .run();
  }

  async completeAttempt(params: {
    attemptId: string;
    status: Exclude<AttemptStatus, 'claimed' | 'in_progress'>;
    httpStatus: number | null;
    responseBodySnippet: string | null;
    errorMessage: string | null;
    completedAt: string;
    durationMs: number;
  }): Promise<void> {
    await this.db
      .prepare(
        `UPDATE delivery_attempts
         SET status = ?,
             http_status = ?,
             response_body_snippet = ?,
             error_message = ?,
             completed_at = ?,
             duration_ms = ?
         WHERE id = ?`,
      )
      .bind(
        params.status,
        params.httpStatus,
        params.responseBodySnippet,
        params.errorMessage,
        params.completedAt,
        params.durationMs,
        params.attemptId,
      )
      .run();
  }
}

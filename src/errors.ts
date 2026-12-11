/** Errors as they are stored in history: plain JSON, rebuilt into typed errors on replay. */
export interface SerializedError {
  name: string;
  message: string;
  nonRetryable?: boolean;
  details?: unknown;
  cause?: SerializedError;
}

/** Thrown by activity or workflow code. `nonRetryable` failures skip the remaining attempts. */
export class ApplicationFailure extends Error {
  override name = "ApplicationFailure";
  constructor(message: string, readonly nonRetryable = false, readonly details?: unknown) { super(message); }
  static nonRetryable(message: string, details?: unknown) { return new ApplicationFailure(message, true, details); }
  static retryable(message: string, details?: unknown) { return new ApplicationFailure(message, false, details); }
}

/** An activity failed after its last attempt. `cause` is the activity's own error. */
export class ActivityFailure extends Error {
  override name = "ActivityFailure";
  constructor(readonly activity: string, readonly failure: SerializedError) { super(`activity ${activity} failed: ${failure.message}`); }
}

export class ChildWorkflowFailure extends Error {
  override name = "ChildWorkflowFailure";
  constructor(readonly childId: string, readonly failure: SerializedError) { super(`child workflow ${childId} failed: ${failure.message}`); }
}

/** Rejects every pending operation when the workflow is cancelled. Catch it to clean up. */
export class CancelledError extends Error {
  override name = "CancelledError";
  constructor(readonly reason = "cancelled") { super(`workflow cancelled: ${reason}`); }
}

/** The workflow code no longer issues the commands its history recorded (code changed under a running workflow). */
export class NonDeterminismError extends Error {
  override name = "NonDeterminismError";
}

export class ActivityTimeoutError extends Error {
  override name = "ActivityTimeoutError";
}

export function serializeError(e: unknown): SerializedError {
  if (e instanceof ActivityFailure || e instanceof ChildWorkflowFailure) return { name: e.name, message: e.message, cause: e.failure };
  if (e instanceof ApplicationFailure) return { name: e.name, message: e.message, nonRetryable: e.nonRetryable, details: e.details };
  if (e instanceof Error) return { name: e.name, message: e.message };
  return { name: "Error", message: String(e) };
}

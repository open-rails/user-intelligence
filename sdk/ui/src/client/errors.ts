/** The inbox's wire error codes, and the client's own for failures without an answer. */
export type InboxErrorCode =
  | "unauthenticated"
  | "forbidden"
  | "not_found"
  | "invalid_request"
  | "conflict"
  | "payload_too_large"
  | "malformed_batch"
  | "unsupported_media_type"
  | "internal_error"
  | "network_error"
  | "invalid_response"
  | "unknown_error"
  | (string & {})

/** A refused or failed request. status is 0 when no answer arrived. */
export class InboxError extends Error {
  readonly status: number
  readonly code: InboxErrorCode

  constructor(status: number, code: InboxErrorCode, message: string) {
    super(message)
    this.name = "InboxError"
    this.status = status
    this.code = code
  }
}

/** Alias for InboxError for standalone / multi-subsystem User Intelligence clients. */
export const UserIntelligenceError = InboxError
export type UserIntelligenceError = InboxError

/** Reads the {"error":{"code","message"}} envelope of a failed response. */
export async function readInboxError(res: Response): Promise<InboxError> {
  let body: unknown
  try {
    body = await res.json()
  } catch {
    body = undefined
  }
  const err = (body as { error?: { code?: unknown; message?: unknown } } | undefined)?.error
  const code = typeof err?.code === "string" ? err.code : res.status === 401 ? "unauthenticated" : "unknown_error"
  const message = typeof err?.message === "string" ? err.message : `HTTP ${res.status}`
  return new InboxError(res.status, code, message)
}

/** Parses a JSON success response, wrapping non-JSON or malformed bodies as InboxError. */
export async function readInboxJSON<T>(res: Response): Promise<T> {
  try {
    return (await res.json()) as T
  } catch (error) {
    throw new InboxError(res.status, "invalid_response", error instanceof Error ? error.message : String(error))
  }
}

/** Any failure as an InboxError, so a host translates one thing: code. */
export function toInboxError(error: unknown): InboxError {
  if (error instanceof InboxError) return error
  const message = error instanceof Error ? error.message : String(error)
  return new InboxError(0, error instanceof TypeError ? "network_error" : "unknown_error", message)
}

import { InboxError, readInboxError, readInboxJSON, toInboxError } from "./client/errors.js"
import { resolveClientHeaders, type BaseClientOptions } from "./client/headers.js"

/** External subject a behavioral event refers to, such as a ContentKit post or item. */
export interface BehaviorSubject {
  system: string
  type: string
  id: string
}

/** One behavioral event submitted to POST /behavior/events. */
export interface BehaviorEventInput {
  kind: string
  visitor_id?: string
  visitor_token?: string
  subject?: BehaviorSubject
  surface?: string
  value?: number
  properties?: Record<string, unknown>
  occurred_at?: string
}

/** Server acknowledgement for recorded behavioral events. */
export interface BehaviorRecordResult {
  id?: string
  occurred_at?: string
  events?: readonly Record<string, unknown>[]
}

/** Configuration for createBehaviorClient. */
export type BehaviorClientOptions = BaseClientOptions

export interface BehaviorClient {
  /** Records a single behavioral event or batch of events via POST /behavior/events. */
  record(
    events: BehaviorEventInput | readonly BehaviorEventInput[],
    signal?: AbortSignal
  ): Promise<BehaviorRecordResult>
  /** Stitches an anonymous visitor token to the authenticated user via POST /behavior/identify. */
  identify(visitorToken: string, signal?: AbortSignal): Promise<void>
}

/**
 * Creates a browser/Node client for User Intelligence behavioral event ingestion
 * (POST /behavior/events and POST /behavior/identify).
 */
export function createBehaviorClient(options: BehaviorClientOptions): BehaviorClient {
  const base = options.baseUrl.replace(/\/+$/, "")
  const send = options.fetch ?? ((input: RequestInfo | URL, init?: RequestInit) => globalThis.fetch(input, init))

  const post = async (endpoint: string, payload: unknown, signal?: AbortSignal): Promise<Response> => {
    let headers: Headers
    try {
      ;({ headers } = await resolveClientHeaders(options, true))
    } catch (error) {
      if (signal?.aborted) throw error
      throw toInboxError(error)
    }
    let res: Response
    try {
      res = await send(`${base}${endpoint}`, {
        method: "POST",
        headers,
        signal,
        body: JSON.stringify(payload),
      })
    } catch (error) {
      if (signal?.aborted) throw error
      throw new InboxError(0, "network_error", error instanceof Error ? error.message : String(error))
    }
    if (!res.ok) throw await readInboxError(res)
    return res
  }

  return {
    async record(events, signal) {
      const payload = Array.isArray(events) ? { events } : events
      const res = await post("/behavior/events", payload, signal)
      if (res.status === 204) return {}
      return readInboxJSON<BehaviorRecordResult>(res)
    },

    async identify(visitorToken, signal) {
      await post("/behavior/identify", { visitor_id: visitorToken }, signal)
    },
  }
}

import { InboxError, readInboxError, readInboxJSON, toInboxError } from "./errors.js"
import { resolveClientHeaders, type BaseClientOptions } from "./headers.js"
import type { FeedbackAnswer, FeedbackInput, NotificationItem, NotificationListOptions, NotificationPage } from "./types.js"

export type InboxClientOptions = BaseClientOptions

export interface InboxClient {
  list(options?: NotificationListOptions, signal?: AbortSignal): Promise<NotificationPage>
  get(id: string, signal?: AbortSignal): Promise<NotificationItem>
  /** Marks read (or unread with false). Never resolves the work an item describes. */
  setRead(id: string, read?: boolean, signal?: AbortSignal): Promise<NotificationItem>
  /** Archives (or restores with false). */
  setDismissed(id: string, dismissed?: boolean, signal?: AbortSignal): Promise<NotificationItem>
  /** Records the user's answer to a prompt; every call is a new answer. */
  submitFeedback(feedback: FeedbackInput, signal?: AbortSignal): Promise<FeedbackAnswer>
  /** Calls listener after each change made through this client and on refresh(). */
  subscribe(listener: () => void): () => void
  /** Tells every view on this client to read again. */
  refresh(): void
}

/**
 * The signed-in user's inbox and feedback. A client belongs to one user: make
 * a new one, or call refresh(), when the user signs in, out or switches.
 */
export function createInboxClient(options: InboxClientOptions): InboxClient {
  const base = options.baseUrl.replace(/\/+$/, "")
  const send = options.fetch ?? ((input, init) => globalThis.fetch(input, init))
  const listeners = new Set<() => void>()
  const refresh = () => {
    for (const listener of listeners) listener()
  }

  const request = async <T>(
    method: string,
    path: string,
    { signal, query, body }: { signal?: AbortSignal; query?: URLSearchParams; body?: unknown } = {}
  ): Promise<T> => {
    let headers: Headers
    try {
      ;({ headers } = await resolveClientHeaders(options, body !== undefined))
    } catch (error) {
      if (signal?.aborted) throw error
      throw toInboxError(error)
    }
    const search = query?.toString()
    const url = base + path + (search ? `?${search}` : "")
    let res: Response
    try {
      res = await send(url, { method, headers, signal, body: body === undefined ? undefined : JSON.stringify(body) })
    } catch (error) {
      if (signal?.aborted) throw error
      throw new InboxError(0, "network_error", error instanceof Error ? error.message : String(error))
    }
    if (!res.ok) throw await readInboxError(res)
    return readInboxJSON<T>(res)
  }
  const item = (id: string) => `/me/notifications/${encodeURIComponent(id)}`
  const change = async (id: string, operation: "read" | "dismiss", on: boolean, signal?: AbortSignal) => {
    const changed = await request<NotificationItem>(on ? "PUT" : "DELETE", `${item(id)}/${operation}`, { signal })
    refresh()
    return changed
  }

  return {
    list(o = {}, signal) {
      const query = new URLSearchParams()
      if (o.limit !== undefined) query.set("limit", String(o.limit))
      if (o.cursor) query.set("cursor", o.cursor)
      if (o.unread) query.set("unread", "true")
      if (o.dismissed) query.set("dismissed", "true")
      return request("GET", "/me/notifications", { signal, query })
    },
    get: (id, signal) => request("GET", item(id), { signal }),
    setRead: (id, read = true, signal) => change(id, "read", read, signal),
    setDismissed: (id, dismissed = true, signal) => change(id, "dismiss", dismissed, signal),
    submitFeedback: ({ prompt, subject, text }, signal) =>
      request("POST", "/me/feedback", { signal, body: { prompt, subject: subject ?? null, text } }),
    subscribe(listener) {
      listeners.add(listener)
      return () => {
        listeners.delete(listener)
      }
    },
    refresh,
  }
}

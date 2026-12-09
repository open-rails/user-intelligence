import { InboxError, readInboxError, readInboxJSON, toInboxError } from "./client/errors.js"

/** External subject a poll may attach to, such as a ContentKit post or channel. */
export interface PollSubject {
  system: string
  type: string
  id: string
}

/** One selectable option in a poll question. */
export interface PollOption {
  id: string
  question_id: string
  label: string
  image_key?: string
  position: number
  vote_count: number
  /** Fraction of unique voters (vote_count / total_voters, 0 when total_voters === 0). */
  voter_share: number
}

/** A single-select (max_choices === 1) or multi-select (max_choices > 1) poll question. */
export interface PollQuestion {
  id: string
  scope: string
  question: string
  language: string
  max_choices: number
  allow_vote_change: boolean
  is_active: boolean
  live_at: string
  closes_at: string | null
  subject: PollSubject | null
  options: PollOption[]
  total_voters: number
  total_votes: number
  viewer_choices: string[]
  created_at: string
  updated_at: string
}

export interface PollListOptions {
  language?: string
  subject?: PollSubject
  /** Overrides getVisitorId() for this request. */
  visitorId?: string
}

export interface PollsClientOptions {
  /** Base URL where the polls HTTP handler is mounted, such as "/api/polls". */
  baseUrl: string
  /** Returns the signed-in user's bearer access token, or null/undefined when anonymous. */
  getAccessToken?: () => string | null | undefined | Promise<string | null | undefined>
  /** Returns an opaque first-party visitor_id for anonymous voting and viewer_choices. */
  getVisitorId?: () => string | null | undefined | Promise<string | null | undefined>
  /** Extra headers for every request; a function is read per request. */
  headers?: HeadersInit | (() => HeadersInit | Promise<HeadersInit>)
  /** Custom fetch implementation; defaults to globalThis.fetch. */
  fetch?: typeof fetch
}

export interface PollsClient {
  /** Lists active live poll questions, optionally filtered by language or subject. */
  listQuestions(options?: PollListOptions, signal?: AbortSignal): Promise<PollQuestion[]>
  /** Loads one poll question with option counts and viewer_choices. */
  getQuestion(questionId: string, signal?: AbortSignal): Promise<PollQuestion>
  /** Submits a single or multi-select vote and returns the updated question. */
  vote(questionId: string, optionIds: string | readonly string[], signal?: AbortSignal): Promise<PollQuestion>
}

interface ListQuestionsResponse {
  questions?: PollQuestion[]
}

/**
 * Creates a browser/Node client for the User Intelligence polls HTTP handler.
 */
export function createPollsClient(options: PollsClientOptions): PollsClient {
  const base = options.baseUrl.replace(/\/+$/, "")
  const send = options.fetch ?? ((input: RequestInfo | URL, init?: RequestInit) => globalThis.fetch(input, init))

  const resolveVisitorId = async (override?: string, signal?: AbortSignal): Promise<string | undefined> => {
    try {
      const raw = override ?? (options.getVisitorId ? await options.getVisitorId() : undefined)
      const trimmed = raw?.trim()
      return trimmed ? trimmed : undefined
    } catch (error) {
      if (signal?.aborted) throw error
      throw toInboxError(error)
    }
  }

  const buildHeaders = async (
    hasBody: boolean,
    signal?: AbortSignal
  ): Promise<{ headers: Headers; authenticated: boolean }> => {
    try {
      const extra = typeof options.headers === "function" ? await options.headers() : options.headers
      const headers = new Headers(extra)
      headers.set("Accept", "application/json")
      if (hasBody) headers.set("Content-Type", "application/json")
      let authenticated = headers.has("Authorization")
      if (options.getAccessToken) {
        const token = await options.getAccessToken()
        if (token && token.trim() !== "") {
          headers.set("Authorization", `Bearer ${token.trim()}`)
          authenticated = true
        }
      }
      return { headers, authenticated }
    } catch (error) {
      if (signal?.aborted) throw error
      throw toInboxError(error)
    }
  }

  const request = async <T>(
    method: string,
    path: string,
    {
      signal,
      query,
      body,
      visitorIdOverride,
      sendVisitorHeader = false,
      attachVisitorToBody = false,
    }: {
      signal?: AbortSignal
      query?: URLSearchParams
      body?: Record<string, unknown>
      visitorIdOverride?: string
      sendVisitorHeader?: boolean
      attachVisitorToBody?: boolean
    } = {}
  ): Promise<T> => {
    const { headers, authenticated } = await buildHeaders(body !== undefined, signal)
    let payload = body
    if (!authenticated && (sendVisitorHeader || attachVisitorToBody)) {
      const visitorId = await resolveVisitorId(visitorIdOverride, signal)
      if (visitorId) {
        if (sendVisitorHeader) headers.set("X-Visitor-Id", visitorId)
        if (attachVisitorToBody && payload) payload = { ...payload, visitor_id: visitorId }
      }
    }
    const search = query?.toString()
    const url = base + path + (search ? `?${search}` : "")
    let res: Response
    try {
      res = await send(url, {
        method,
        headers,
        signal,
        body: payload === undefined ? undefined : JSON.stringify(payload),
      })
    } catch (error) {
      if (signal?.aborted) throw error
      throw new InboxError(0, "network_error", error instanceof Error ? error.message : String(error))
    }
    if (!res.ok) throw await readInboxError(res)
    return readInboxJSON<T>(res)
  }

  return {
    async listQuestions(listOpts = {}, signal) {
      const query = new URLSearchParams()
      if (listOpts.language) query.set("language", listOpts.language)
      if (listOpts.subject) {
        query.set("subject_system", listOpts.subject.system)
        query.set("subject_type", listOpts.subject.type)
        query.set("subject_id", listOpts.subject.id)
      }
      const data = await request<ListQuestionsResponse>("GET", "/questions", {
        signal,
        query,
        visitorIdOverride: listOpts.visitorId,
        sendVisitorHeader: true,
      })
      return data.questions ?? []
    },

    async getQuestion(questionId, signal) {
      return request<PollQuestion>("GET", `/questions/${encodeURIComponent(questionId)}`, {
        signal,
        sendVisitorHeader: true,
      })
    },

    async vote(questionId, optionIds, signal) {
      const ids = Array.isArray(optionIds) ? [...optionIds] : [optionIds]
      return request<PollQuestion>("POST", `/questions/${encodeURIComponent(questionId)}/vote`, {
        signal,
        body: { option_ids: ids },
        attachVisitorToBody: true,
      })
    },
  }
}

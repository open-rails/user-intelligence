import { InboxError, readInboxError, readInboxJSON, toInboxError } from "./client/errors.js"
import { resolveClientHeaders, type BaseClientOptions } from "./client/headers.js"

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
  app_id?: string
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

/** Cursor-paginated page of poll questions returned by GET /questions. */
export interface PollQuestionPage {
  items: PollQuestion[]
  next_cursor: string
  has_more: boolean
}

export interface PollListOptions {
  language?: string
  subject?: PollSubject
  /** Include closed/past polls alongside currently open polls. */
  includeClosed?: boolean
  /** Restrict results to polls whose live_at falls in the given UTC month ("YYYY-MM"). */
  month?: string
  /** Maximum number of polls to return (1-100). */
  limit?: number
  /** Keyset pagination cursor from a previous page. */
  cursor?: string
  /** Overrides getAnonymousId() for this request. */
  anonymousId?: string
}

export interface PollsClientOptions extends BaseClientOptions {
  /** Returns an opaque first-party anonymous_id for anonymous voting and viewer_choices. */
  getAnonymousId?: () => string | null | undefined | Promise<string | null | undefined>
}

export interface PollsClient {
  /** Lists poll questions, optionally filtered by language, subject, month, or closed status. */
  listQuestions(options?: PollListOptions, signal?: AbortSignal): Promise<PollQuestion[]>
  /** Loads one poll question with option counts and viewer_choices. */
  getQuestion(questionId: string, signal?: AbortSignal): Promise<PollQuestion>
  /** Submits a single or multi-select vote and returns the updated question. */
  vote(questionId: string, optionIds: string | readonly string[], signal?: AbortSignal): Promise<PollQuestion>
}

export interface AdminPollListOptions {
  language?: string
  subject?: PollSubject
  /** Defaults to true on polls.AdminHandler. */
  includeClosed?: boolean
  /** Defaults to true on polls.AdminHandler. */
  includeInactive?: boolean
  /** Restrict results to polls whose live_at falls in the given UTC month ("YYYY-MM"). */
  month?: string
  /** Maximum number of polls to return (1-100). */
  limit?: number
  /** Keyset pagination cursor from a previous page. */
  cursor?: string
}

export interface CreatePollOptionInput {
  id?: string
  label: string
  image_key?: string
}

export interface CreatePollQuestionInput {
  id?: string
  question: string
  language?: string
  max_choices?: number
  allow_vote_change?: boolean
  is_active?: boolean
  live_at?: string
  closes_at?: string | null
  subject?: PollSubject
  options: CreatePollOptionInput[]
}

export interface UpdatePollQuestionInput {
  question?: string
  language?: string
  max_choices?: number
  allow_vote_change?: boolean
  closes_at?: string | null
  options?: CreatePollOptionInput[]
}

export type PollsAdminClientOptions = BaseClientOptions

export interface PollsAdminClient {
  /** Lists cursor-paginated poll questions (including drafts and closed polls by default). */
  listQuestions(options?: AdminPollListOptions, signal?: AbortSignal): Promise<PollQuestionPage>
  /** Loads any poll question by ID, including drafts, scheduled, and closed polls. */
  getQuestion(questionId: string, signal?: AbortSignal): Promise<PollQuestion>
  /** Creates a single-select or multi-select poll question (2-20 options). */
  createQuestion(input: CreatePollQuestionInput, signal?: AbortSignal): Promise<PollQuestion>
  /** Updates an existing poll question (metadata on any poll; options/max_choices on drafts). */
  updateQuestion(questionId: string, input: UpdatePollQuestionInput, signal?: AbortSignal): Promise<PollQuestion>
  /** Publishes an unpublished draft poll question and returns the live question. */
  publishQuestion(questionId: string, signal?: AbortSignal): Promise<PollQuestion>
  /** Closes a poll question immediately and returns its final tallies. */
  closeQuestion(questionId: string, signal?: AbortSignal): Promise<PollQuestion>
  /** Reopens a closed poll question and returns the active question. */
  reopenQuestion(questionId: string, signal?: AbortSignal): Promise<PollQuestion>
  /** Calls listener when refresh() is triggered. */
  subscribe(listener: () => void): () => void
  /** Tells every mounted admin view on this client to reload. */
  refresh(): void
}

interface ListQuestionsResponse {
  items?: PollQuestion[]
  next_cursor?: string
  has_more?: boolean
}

/**
 * Creates a browser/Node client for the User Intelligence polls HTTP handler.
 */
export function createPollsClient(options: PollsClientOptions): PollsClient {
  const base = options.baseUrl.replace(/\/+$/, "")
  const send = options.fetch ?? ((input: RequestInfo | URL, init?: RequestInit) => globalThis.fetch(input, init))

  const resolveAnonymousId = async (override?: string, signal?: AbortSignal): Promise<string | undefined> => {
    try {
      const raw = override ?? (options.getAnonymousId ? await options.getAnonymousId() : undefined)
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
      const { headers, userAuthenticated } = await resolveClientHeaders(options, hasBody)
      return { headers, authenticated: userAuthenticated }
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
      anonymousIdOverride,
      sendAnonymousHeader = false,
      attachAnonymousToBody = false,
    }: {
      signal?: AbortSignal
      query?: URLSearchParams
      body?: Record<string, unknown>
      anonymousIdOverride?: string
      sendAnonymousHeader?: boolean
      attachAnonymousToBody?: boolean
    } = {}
  ): Promise<T> => {
    const { headers, authenticated } = await buildHeaders(body !== undefined, signal)
    let payload = body
    if (!authenticated && (sendAnonymousHeader || attachAnonymousToBody)) {
      const anonymousId = await resolveAnonymousId(anonymousIdOverride, signal)
      if (anonymousId) {
        if (sendAnonymousHeader) headers.set("X-Anonymous-Id", anonymousId)
        if (attachAnonymousToBody && payload) payload = { ...payload, anonymous_id: anonymousId }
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
      if (listOpts.includeClosed) query.set("include_closed", "true")
      if (listOpts.month) query.set("month", listOpts.month)
      if (listOpts.limit !== undefined) query.set("limit", String(listOpts.limit))
      if (listOpts.cursor) query.set("cursor", listOpts.cursor)
      const data = await request<ListQuestionsResponse>("GET", "/questions", {
        signal,
        query,
        anonymousIdOverride: listOpts.anonymousId,
        sendAnonymousHeader: true,
      })
      return data.items ?? []
    },

    async getQuestion(questionId, signal) {
      return request<PollQuestion>("GET", `/questions/${encodeURIComponent(questionId)}`, {
        signal,
        sendAnonymousHeader: true,
      })
    },

    async vote(questionId, optionIds, signal) {
      const ids = Array.isArray(optionIds) ? [...optionIds] : [optionIds]
      return request<PollQuestion>("POST", `/questions/${encodeURIComponent(questionId)}/vote`, {
        signal,
        body: { option_ids: ids },
        attachAnonymousToBody: true,
      })
    },
  }
}

/**
 * Creates a browser/Node operator client for polls.AdminHandler
 * (GET /questions, POST /questions, GET /questions/{id}, PATCH /questions/{id},
 * POST /questions/{id}/publish, POST /questions/{id}/close,
 * POST /questions/{id}/reopen).
 */
export function createPollsAdminClient(options: PollsAdminClientOptions): PollsAdminClient {
  const base = options.baseUrl.replace(/\/+$/, "")
  const send = options.fetch ?? ((input: RequestInfo | URL, init?: RequestInit) => globalThis.fetch(input, init))
  const listeners = new Set<() => void>()

  const refresh = () => {
    for (const listener of listeners) listener()
  }

  const buildHeaders = async (hasBody: boolean, signal?: AbortSignal): Promise<Headers> => {
    try {
      const { headers } = await resolveClientHeaders(options, hasBody)
      return headers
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
    }: {
      signal?: AbortSignal
      query?: URLSearchParams
      body?: unknown
    } = {}
  ): Promise<T> => {
    const hasBody = body !== undefined
    const headers = await buildHeaders(hasBody, signal)
    const search = query?.toString()
    const url = `${base}${path}${search ? `?${search}` : ""}`
    let res: Response
    try {
      res = await send(url, {
        method,
        headers,
        signal,
        body: hasBody ? JSON.stringify(body) : undefined,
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
      if (listOpts.includeClosed !== undefined) query.set("include_closed", String(listOpts.includeClosed))
      if (listOpts.includeInactive !== undefined) query.set("include_inactive", String(listOpts.includeInactive))
      if (listOpts.language) query.set("language", listOpts.language)
      if (listOpts.month) query.set("month", listOpts.month)
      if (listOpts.subject) {
        query.set("subject_system", listOpts.subject.system)
        query.set("subject_type", listOpts.subject.type)
        query.set("subject_id", listOpts.subject.id)
      }
      if (listOpts.limit !== undefined) query.set("limit", String(listOpts.limit))
      if (listOpts.cursor) query.set("cursor", listOpts.cursor)
      const data = await request<ListQuestionsResponse>("GET", "/questions", { signal, query })
      return {
        items: data.items ?? [],
        next_cursor: data.next_cursor ?? "",
        has_more: Boolean(data.has_more),
      }
    },

    getQuestion(questionId, signal) {
      return request<PollQuestion>("GET", `/questions/${encodeURIComponent(questionId)}`, { signal })
    },

    createQuestion(input, signal) {
      return request<PollQuestion>("POST", "/questions", { signal, body: input })
    },

    updateQuestion(questionId, input, signal) {
      return request<PollQuestion>("PATCH", `/questions/${encodeURIComponent(questionId)}`, { signal, body: input })
    },

    publishQuestion(questionId, signal) {
      return request<PollQuestion>("POST", `/questions/${encodeURIComponent(questionId)}/publish`, { signal })
    },

    closeQuestion(questionId, signal) {
      return request<PollQuestion>("POST", `/questions/${encodeURIComponent(questionId)}/close`, { signal })
    },

    reopenQuestion(questionId, signal) {
      return request<PollQuestion>("POST", `/questions/${encodeURIComponent(questionId)}/reopen`, { signal })
    },

    subscribe(listener) {
      listeners.add(listener)
      return () => {
        listeners.delete(listener)
      }
    },

    refresh,
  }
}

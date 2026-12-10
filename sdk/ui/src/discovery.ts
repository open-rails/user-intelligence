import { InboxError, readInboxError, readInboxJSON, toInboxError } from "./client/errors.js"

const QUERY_TOKEN_PREFIX = "uiqt_"
const DEFAULT_REFRESH_BUFFER_SECONDS = 30
const DEFAULT_PATH_PREFIX = "/v1"

export interface FacetEq {
  key: string
  value: string
}

export interface FacetIn {
  key: string
  values: string[]
}

export interface NumRange {
  key: string
  min?: number
  max?: number
  min_exclusive?: boolean
  max_exclusive?: boolean
}

export interface Filter {
  and?: Filter[]
  or?: Filter[]
  not?: Filter
  facet_eq?: FacetEq
  facet_in?: FacetIn
  num_range?: NumRange
  kind_in?: string[]
  tag_in?: string[]
  creator_in?: string[]
  id_in?: string[]
}

export interface FacetCount {
  value: string
  count: number
}

export type Sort =
  | "relevance"
  | "newest"
  | "oldest"
  | "popular"
  | "popular_day"
  | "popular_week"
  | "popular_month"
  | "popular_all"
  | "title"
  | "random"
  | `numeric:${string}:asc`
  | `numeric:${string}:desc`

export interface RankedItem<TCard = Record<string, unknown>> {
  system: string
  type: string
  id: string
  score: number
  reason?: string
  card?: TCard
}

export interface SearchQuery {
  query?: string
  user_id?: string
  anonymous_id?: string
  system?: string
  type?: string
  surface?: string
  sort?: Sort
  random_seed?: string
  tags?: string[]
  creators?: string[]
  language?: string
  allowed_access_tiers?: string[]
  country?: string
  exclude_ids?: string[]
  exclude_seen?: boolean
  exclude_hidden?: boolean
  filter?: Filter
  limit?: number
  offset?: number
  facets_requested?: string[]
}

export interface RecommendQuery {
  user_id?: string
  anonymous_id?: string
  system?: string
  type?: string
  exclude_ids?: string[]
  exclude_seen?: boolean
  exclude_hidden?: boolean
  tags?: string[]
  creators?: string[]
  language?: string
  allowed_access_tiers?: string[]
  country?: string
  filter?: Filter
  limit?: number
  offset?: number
  facets_requested?: string[]
}

export interface RankingsQuery {
  user_id?: string
  anonymous_id?: string
  system?: string
  type?: string
  /** Window duration in Go time.Duration nanoseconds (optional; defaults to 7d on server). */
  window?: number
  all_time?: boolean
  /** Inclusive UTC start timestamp (RFC3339). Mutually exclusive with window and all_time. */
  from?: string
  /** Exclusive UTC end timestamp (RFC3339). Requires from. */
  to?: string
  tags?: string[]
  creators?: string[]
  language?: string
  allowed_access_tiers?: string[]
  country?: string
  exclude_ids?: string[]
  exclude_seen?: boolean
  exclude_hidden?: boolean
  filter?: Filter
  limit?: number
  offset?: number
  facets_requested?: string[]
}

export interface SimilarQuery {
  system?: string
  type?: string
  id: string
  user_id?: string
  anonymous_id?: string
  tags?: string[]
  creators?: string[]
  language?: string
  allowed_access_tiers?: string[]
  country?: string
  exclude_ids?: string[]
  exclude_seen?: boolean
  exclude_hidden?: boolean
  filter?: Filter
  limit?: number
  offset?: number
  facets_requested?: string[]
}

export interface DiscoveryResult<TCard = Record<string, unknown>> {
  request_id?: string
  items: RankedItem<TCard>[]
  total: number
  has_more: boolean
  facet_counts?: Record<string, FacetCount[]>
  model: string
  generated_at: string
}

export type SearchResult<TCard = Record<string, unknown>> = DiscoveryResult<TCard>
export type RecommendResult<TCard = Record<string, unknown>> = DiscoveryResult<TCard>
export type RankingsResult<TCard = Record<string, unknown>> = DiscoveryResult<TCard>
export type SimilarResult<TCard = Record<string, unknown>> = DiscoveryResult<TCard>

export interface DiscoveryRequestOptions {
  signal?: AbortSignal
}

export interface DiscoveryClientOptions {
  /** Base URL where User Intelligence or the host's mounted DiscoveryHandler is served. */
  baseUrl: string
  /** Returns a short-lived signed query token (asymmetric JWS "discovery+jwt" or legacy HMAC "uiqt_...") from the host backend. */
  getToken: () => string | Promise<string>
  /** Seconds before token `exp` to proactively refresh. Default: 30. */
  refreshBufferSeconds?: number
  /** Custom fetch implementation; defaults to globalThis.fetch. */
  fetch?: typeof fetch
  /** Extra headers for every request; a function is evaluated per request. */
  headers?: HeadersInit | (() => HeadersInit | Promise<HeadersInit>)
  /** Optional tenant scope sent via X-UI-Expected-Scope and checked against X-UI-Bound-Scope. */
  expectedScope?: string
  /** Path prefix before /search, /recommend, /rankings, /similar. Default: "/v1". Pass "" for embedded mounts. */
  pathPrefix?: string
  /** Optional clock override returning Unix milliseconds (primarily for tests). */
  now?: () => number
}

export interface DiscoveryClient {
  search<TCard = Record<string, unknown>>(
    query?: SearchQuery,
    options?: DiscoveryRequestOptions
  ): Promise<SearchResult<TCard>>
  recommend<TCard = Record<string, unknown>>(
    query?: RecommendQuery,
    options?: DiscoveryRequestOptions
  ): Promise<RecommendResult<TCard>>
  rankings<TCard = Record<string, unknown>>(
    query?: RankingsQuery,
    options?: DiscoveryRequestOptions
  ): Promise<RankingsResult<TCard>>
  similar<TCard = Record<string, unknown>>(
    query: SimilarQuery,
    options?: DiscoveryRequestOptions
  ): Promise<SimilarResult<TCard>>
  invalidateToken(): void
}

interface CachedToken {
  token: string
  exp: number | undefined
}

function decodeBase64UrlToString(b64url: string): string | undefined {
  try {
    const padded = b64url.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (b64url.length % 4)) % 4)
    if (typeof atob === "function") {
      const bin = atob(padded)
      const bytes = new Uint8Array(bin.length)
      for (let i = 0; i < bin.length; i++) {
        bytes[i] = bin.charCodeAt(i)
      }
      return new TextDecoder().decode(bytes)
    }
    if (typeof Buffer !== "undefined") {
      return Buffer.from(padded, "base64").toString("utf8")
    }
  } catch {
    return undefined
  }
  return undefined
}

/**
 * Extracts the non-secret `exp` claim (Unix seconds) from either:
 * - a 3-part asymmetric JWS (`<header>.<payload>.<sig>`), or
 * - a 2-part HMAC query token (`uiqt_<payload>.<sig>`).
 */
function decodeQueryTokenExp(token: string): number | undefined {
  let payloadSegment: string
  if (token.startsWith(QUERY_TOKEN_PREFIX)) {
    const rest = token.slice(QUERY_TOKEN_PREFIX.length)
    const dot = rest.indexOf(".")
    if (dot <= 0) return undefined
    payloadSegment = rest.slice(0, dot)
  } else {
    const parts = token.split(".")
    if (parts.length !== 3 || !parts[0] || !parts[1] || !parts[2]) {
      return undefined
    }
    payloadSegment = parts[1]
  }
  const decoded = decodeBase64UrlToString(payloadSegment)
  if (!decoded) return undefined
  try {
    const parsed = JSON.parse(decoded) as { exp?: unknown }
    if (typeof parsed.exp === "number" && Number.isFinite(parsed.exp) && parsed.exp > 0) {
      return parsed.exp
    }
  } catch {
    return undefined
  }
  return undefined
}

function normalizePathPrefix(prefix: string | undefined): string {
  const raw = prefix === undefined ? DEFAULT_PATH_PREFIX : prefix
  const trimmed = raw.trim().replace(/\/+$/, "")
  if (trimmed === "") return ""
  return trimmed.startsWith("/") ? trimmed : `/${trimmed}`
}

export function createDiscoveryClient(options: DiscoveryClientOptions): DiscoveryClient {
  const baseUrl = options.baseUrl.replace(/\/+$/, "")
  const pathPrefix = normalizePathPrefix(options.pathPrefix)
  const refreshBuffer =
    typeof options.refreshBufferSeconds === "number" && options.refreshBufferSeconds >= 0
      ? options.refreshBufferSeconds
      : DEFAULT_REFRESH_BUFFER_SECONDS
  const expectedScope = options.expectedScope?.trim() || undefined
  const nowMs = options.now ?? (() => Date.now())
  const fetchImpl: typeof fetch = options.fetch ?? ((input, init) => globalThis.fetch(input, init))

  let cached: CachedToken | null = null
  let inflight: Promise<string> | null = null
  let generation = 0

  function isFresh(entry: CachedToken): boolean {
    if (entry.exp === undefined) return true
    const nowSec = nowMs() / 1000
    return nowSec < entry.exp - refreshBuffer
  }

  function invalidateToken(): void {
    generation += 1
    cached = null
    inflight = null
  }

  async function resolveToken(): Promise<string> {
    if (cached && isFresh(cached)) {
      return cached.token
    }
    if (inflight) {
      return inflight
    }
    const gen = generation
    const promise = (async () => {
      let raw: string
      try {
        raw = await options.getToken()
      } catch (err) {
        throw toInboxError(err)
      }
      const token = typeof raw === "string" ? raw.trim() : ""
      if (!token) {
        throw new InboxError(0, "unauthenticated", "getToken returned an empty query token")
      }
      if (gen === generation) {
        cached = { token, exp: decodeQueryTokenExp(token) }
      }
      return token
    })()

    inflight = promise
    try {
      return await promise
    } finally {
      if (inflight === promise) {
        inflight = null
      }
    }
  }

  async function buildHeaders(token: string): Promise<Headers> {
    let extra: HeadersInit | undefined
    try {
      extra = typeof options.headers === "function" ? await options.headers() : options.headers
    } catch (err) {
      throw toInboxError(err)
    }
    const headers = new Headers(extra)
    headers.set("Accept", "application/json")
    headers.set("Content-Type", "application/json")
    headers.set("Authorization", `Bearer ${token}`)
    if (expectedScope) {
      headers.set("X-UI-Expected-Scope", expectedScope)
    }
    return headers
  }

  async function post<TRes>(
    endpoint: "search" | "recommend" | "rankings" | "similar",
    body: unknown,
    reqOpts?: DiscoveryRequestOptions
  ): Promise<TRes> {
    const url = `${baseUrl}${pathPrefix}/${endpoint}`
    const payload = JSON.stringify(body ?? {})

    const execute = async (token: string): Promise<Response> => {
      const headers = await buildHeaders(token)
      try {
        return await fetchImpl(url, {
          method: "POST",
          headers,
          body: payload,
          signal: reqOpts?.signal,
        })
      } catch (err) {
        throw toInboxError(err)
      }
    }

    let token = await resolveToken()
    let res = await execute(token)

    if (res.status === 401) {
      invalidateToken()
      token = await resolveToken()
      res = await execute(token)
    }

    if (!res.ok) {
      throw await readInboxError(res)
    }

    if (expectedScope) {
      const bound = res.headers.get("X-UI-Bound-Scope")
      if (bound !== null && bound.trim() !== expectedScope) {
        throw new InboxError(
          res.status,
          "scope_mismatch",
          `expected scope ${expectedScope}, got ${bound.trim() || "(empty)"}`
        )
      }
    }

    return readInboxJSON<TRes>(res)
  }

  return {
    search<TCard = Record<string, unknown>>(
      query?: SearchQuery,
      reqOpts?: DiscoveryRequestOptions
    ): Promise<SearchResult<TCard>> {
      return post<SearchResult<TCard>>("search", query ?? {}, reqOpts)
    },
    recommend<TCard = Record<string, unknown>>(
      query?: RecommendQuery,
      reqOpts?: DiscoveryRequestOptions
    ): Promise<RecommendResult<TCard>> {
      return post<RecommendResult<TCard>>("recommend", query ?? {}, reqOpts)
    },
    rankings<TCard = Record<string, unknown>>(
      query?: RankingsQuery,
      reqOpts?: DiscoveryRequestOptions
    ): Promise<RankingsResult<TCard>> {
      return post<RankingsResult<TCard>>("rankings", query ?? {}, reqOpts)
    },
    similar<TCard = Record<string, unknown>>(
      query: SimilarQuery,
      reqOpts?: DiscoveryRequestOptions
    ): Promise<SimilarResult<TCard>> {
      return post<SimilarResult<TCard>>("similar", query, reqOpts)
    },
    invalidateToken,
  }
}

import assert from "node:assert/strict"
import test from "node:test"
import {
  UserIntelligenceError,
  createDiscoveryClient as createDiscoveryClientFromClient,
} from "@openrails/user-intelligence-ui/client"
import {
  createDiscoveryClient,
  type Filter,
  type SearchResult,
  type SimilarResult,
} from "@openrails/user-intelligence-ui/discovery"

interface TestCard {
  slug: string
  pages: number
}

function makeFakeQueryToken(claims: Record<string, unknown>, sig = "c2lnbmF0dXJl"): string {
  const payload = Buffer.from(JSON.stringify(claims), "utf8").toString("base64url")
  return `uiqt_${payload}.${sig}`
}

function makeFakeAsymmetricQueryToken(claims: Record<string, unknown>, sig = "bWxkc2Etc2ln"): string {
  const header = Buffer.from(
    JSON.stringify({ alg: "ML-DSA-65", kid: "mldsa-1", typ: "discovery+jwt" }),
    "utf8"
  ).toString("base64url")
  const payload = Buffer.from(JSON.stringify(claims), "utf8").toString("base64url")
  return `${header}.${payload}.${sig}`
}

test("createDiscoveryClient caches token, singleflights concurrent getToken calls, and proactively refreshes before exp", async () => {
  assert.equal(createDiscoveryClient, createDiscoveryClientFromClient)

  let nowSec = 1_796_900_000
  let tokenFetches = 0
  const seenAuth: string[] = []

  const client = createDiscoveryClient({
    baseUrl: "https://ui.example.com",
    expectedScope: "site-main",
    refreshBufferSeconds: 30,
    now: () => nowSec * 1000,
    getToken: async () => {
      tokenFetches += 1
      const idx = tokenFetches
      await new Promise((r) => setTimeout(r, 10))
      return makeFakeQueryToken({ scope: "site-main", iat: nowSec, exp: nowSec + 120 }, `sig${idx}`)
    },
    fetch: async (input, init) => {
      const headers = new Headers(init?.headers)
      seenAuth.push(headers.get("Authorization") ?? "")
      assert.equal(headers.get("X-UI-Expected-Scope"), "site-main")
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url
      assert.ok(url.startsWith("https://ui.example.com/v1/"))
      return Response.json(
        {
          request_id: "req_1",
          model: "baseline-search-v1",
          generated_at: "2026-12-10T12:00:00Z",
          total: 1,
          has_more: false,
          items: [
            {
              system: "contentkit",
              type: "gallery",
              id: "g_1",
              score: 1.5,
              reason: "lexical_match",
              card: { slug: "starlight", pages: 42 },
            },
          ],
        },
        { status: 200, headers: { "X-UI-Bound-Scope": "site-main" } }
      )
    },
  })

  // 3 concurrent calls trigger only ONE getToken() via singleflight.
  const filter: Filter = { facet_eq: { key: "rating", value: "all_ages" } }
  const [s1, r1, k1] = await Promise.all([
    client.search<TestCard>({ query: "starlight", filter, exclude_seen: true, exclude_hidden: true }),
    client.recommend<TestCard>({ exclude_hidden: true }),
    client.rankings<TestCard>({ limit: 10, exclude_seen: true }),
  ])

  assert.equal(tokenFetches, 1)
  assert.equal(seenAuth.length, 3)
  assert.equal(seenAuth[0], seenAuth[1])
  assert.equal(seenAuth[1], seenAuth[2])
  assert.equal(s1.items[0]?.card?.slug, "starlight")
  assert.equal(r1.items[0]?.card?.pages, 42)
  assert.equal(k1.items.length, 1)

  // Still inside fresh window (now = t0 + 89s < exp - 30s = t0 + 90s) -> reuses cached token.
  nowSec += 89
  await client.rankings()
  assert.equal(tokenFetches, 1)

  // Enter proactive refresh window (now = t0 + 90s >= exp - 30s) -> fetches a fresh token!
  nowSec += 1
  await client.rankings()
  assert.equal(tokenFetches, 2)
  assert.notEqual(seenAuth[4], seenAuth[0])

  // Manual invalidateToken() forces immediate refresh on next call.
  client.invalidateToken()
  await client.recommend()
  assert.equal(tokenFetches, 3)
})

test("createDiscoveryClient retries once on HTTP 401 and supports custom pathPrefix for embedded mounts", async () => {
  let tokenVersion = 0
  const calls: Array<{ url: string; auth: string | null; body: Record<string, unknown> }> = []

  const client = createDiscoveryClient({
    baseUrl: "/api/v1/intelligence/",
    pathPrefix: "",
    getToken: () => {
      tokenVersion += 1
      return makeFakeQueryToken(
        { scope: "site-main", iat: 1_796_900_000, exp: 9_999_999_999 },
        `v${tokenVersion}`
      )
    },
    fetch: async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url
      const headers = new Headers(init?.headers)
      const auth = headers.get("Authorization")
      const body = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>
      calls.push({ url, auth, body })

      if (auth?.endsWith(".v1")) {
        return Response.json(
          { error: { code: "unauthenticated", message: "query token expired" } },
          { status: 401 }
        )
      }
      const res: SearchResult<TestCard> = {
        request_id: "req_retry",
        model: "baseline-search-v1",
        generated_at: "2026-12-10T12:00:00Z",
        total: 1,
        has_more: false,
        items: [{ system: "catalog", type: "item", id: "i_1", score: 1, card: { slug: "ok", pages: 10 } }],
      }
      return Response.json(res, { status: 200 })
    },
  })

  const res = await client.search<TestCard>({ query: "nebula", exclude_hidden: true })
  assert.equal(res.request_id, "req_retry")
  assert.equal(tokenVersion, 2)
  assert.equal(calls.length, 2)
  assert.equal(calls[0]?.url, "/api/v1/intelligence/search")
  assert.equal(calls[1]?.url, "/api/v1/intelligence/search")
  assert.ok(calls[0]?.auth?.endsWith(".v1"))
  assert.ok(calls[1]?.auth?.endsWith(".v2"))
  assert.deepEqual(calls[1]?.body, { query: "nebula", exclude_hidden: true })

  // Persistent 401 only retries once and throws UserIntelligenceError.
  let persistFetches = 0
  let persistAttempts = 0
  const failingClient = createDiscoveryClient({
    baseUrl: "https://ui.example.com",
    getToken: () => {
      persistFetches += 1
      return makeFakeQueryToken({ scope: "site-main", exp: 9_999_999_999 }, `bad${persistFetches}`)
    },
    fetch: async () => {
      persistAttempts += 1
      return Response.json(
        { error: { code: "unauthenticated", message: "invalid query token" } },
        { status: 401 }
      )
    },
  })

  await assert.rejects(
    () => failingClient.rankings(),
    (err: unknown) => {
      assert.ok(err instanceof UserIntelligenceError)
      assert.equal(err.status, 401)
      assert.equal(err.code, "unauthenticated")
      return true
    }
  )
  assert.equal(persistFetches, 2)
  assert.equal(persistAttempts, 2)
})

test("createDiscoveryClient rejects mismatched X-UI-Bound-Scope and empty tokens", async () => {
  const mismatchClient = createDiscoveryClient({
    baseUrl: "https://ui.example.com",
    expectedScope: "site-a",
    getToken: () => makeFakeQueryToken({ scope: "site-b", exp: 9_999_999_999 }),
    fetch: async () =>
      Response.json(
        { items: [], model: "baseline-popularity-v1", generated_at: "2026-12-10T12:00:00Z" },
        { status: 200, headers: { "X-UI-Bound-Scope": "site-b" } }
      ),
  })

  await assert.rejects(
    () => mismatchClient.rankings(),
    (err: unknown) => {
      assert.ok(err instanceof UserIntelligenceError)
      assert.equal(err.code, "scope_mismatch")
      return true
    }
  )

  const emptyTokenClient = createDiscoveryClient({
    baseUrl: "https://ui.example.com",
    getToken: () => "   ",
    fetch: async () => {
      throw new Error("should not fetch")
    },
  })
  await assert.rejects(
    () => emptyTokenClient.recommend(),
    (err: unknown) => {
      assert.ok(err instanceof UserIntelligenceError)
      assert.equal(err.code, "unauthenticated")
      return true
    }
  )
})

test("createDiscoveryClient decodes exp, caches, and proactively refreshes 3-part discovery+jwt asymmetric tokens", async () => {
  let nowSec = 1_796_900_000
  let tokenFetches = 0
  const seenAuth: string[] = []

  const client = createDiscoveryClient({
    baseUrl: "https://ui.example.com",
    expectedScope: "site-main",
    refreshBufferSeconds: 30,
    now: () => nowSec * 1000,
    getToken: async () => {
      tokenFetches += 1
      const idx = tokenFetches
      return makeFakeAsymmetricQueryToken(
        {
          iss: "https://auth.example.com",
          aud: "user-intelligence",
          scope: "site-main",
          iat: nowSec,
          exp: nowSec + 120,
        },
        `mldsa_sig_${idx}`
      )
    },
    fetch: async (_input, init) => {
      const headers = new Headers(init?.headers)
      seenAuth.push(headers.get("Authorization") ?? "")
      return Response.json(
        {
          request_id: "req_jws",
          model: "baseline-search-v1",
          generated_at: "2026-12-10T12:00:00Z",
          total: 0,
          has_more: false,
          items: [],
        },
        { status: 200, headers: { "X-UI-Bound-Scope": "site-main" } }
      )
    },
  })

  await Promise.all([client.search({ query: "starlight" }), client.rankings()])
  assert.equal(tokenFetches, 1)
  assert.equal(seenAuth.length, 2)
  assert.equal(seenAuth[0], seenAuth[1])
  assert.ok(seenAuth[0]?.startsWith("Bearer "))
  assert.equal(seenAuth[0]?.slice("Bearer ".length).split(".").length, 3)

  // Still inside fresh window (now = t0 + 89s < exp - 30s = t0 + 90s) -> reuses cached JWS.
  nowSec += 89
  await client.rankings()
  assert.equal(tokenFetches, 1)

  // Enters proactive refresh window (now = t0 + 90s >= exp - 30s) -> fetches a fresh JWS!
  nowSec += 1
  await client.rankings()
  assert.equal(tokenFetches, 2)
  assert.notEqual(seenAuth[3], seenAuth[0])
})

test("createDiscoveryClient supports similar, empty-query browse, sort, id_in, all_time/range rankings, pagination, and facet_counts", async () => {
  const seenCalls: Array<{ url: string; body: Record<string, unknown> }> = []
  const client = createDiscoveryClient({
    baseUrl: "https://ui.example.com",
    expectedScope: "site-main",
    getToken: () => makeFakeQueryToken({ scope: "site-main", system: "contentkit", exp: 9_999_999_999 }),
    fetch: async (input, init) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url
      const body = JSON.parse(String(init?.body ?? "{}")) as Record<string, unknown>
      seenCalls.push({ url, body })

      if (url.endsWith("/v1/similar")) {
        const res: SimilarResult<TestCard> = {
          request_id: "req_sim",
          model: "clickhouse-similar-v1",
          generated_at: "2026-12-10T12:00:00Z",
          total: 5,
          has_more: true,
          facet_counts: { tags: [{ value: "sci-fi", count: 5 }] },
          items: [
            {
              system: "contentkit",
              type: "gallery",
              id: "g_2",
              score: 2.1,
              reason: "co_engaged",
              card: { slug: "nebula", pages: 32 },
            },
          ],
        }
        return Response.json(res, { status: 200, headers: { "X-UI-Bound-Scope": "site-main" } })
      }

      return Response.json(
        {
          request_id: "req_browse",
          model: "baseline-search-v1",
          generated_at: "2026-12-10T12:00:00Z",
          total: 42,
          has_more: true,
          facet_counts: {
            rating: [{ value: "all_ages", count: 42 }],
            tags: [{ value: "mecha", count: 12 }],
          },
          items: [
            {
              system: "contentkit",
              type: "gallery",
              id: "ULID_AbCdEf",
              score: 1,
              reason: "numeric",
              card: { slug: "mecha-zero", pages: 120 },
            },
          ],
        },
        { status: 200, headers: { "X-UI-Bound-Scope": "site-main" } }
      )
    },
  })

  const browse = await client.search<TestCard>({
    sort: "numeric:pages:desc",
    offset: 24,
    limit: 12,
    facets_requested: ["rating", "tags"],
    filter: { id_in: ["ULID_AbCdEf", "ULID_XyZ123"] },
  })
  assert.equal(browse.total, 42)
  assert.equal(browse.has_more, true)
  assert.deepEqual(browse.facet_counts?.tags, [{ value: "mecha", count: 12 }])
  assert.equal(browse.items[0]?.id, "ULID_AbCdEf")

  const allTime = await client.rankings<TestCard>({
    all_time: true,
    offset: 10,
    limit: 5,
    facets_requested: ["tags"],
  })
  assert.equal(allTime.total, 42)

  const ranged = await client.rankings<TestCard>({
    from: "2025-01-01T00:00:00Z",
    to: "2025-06-01T00:00:00Z",
    limit: 10,
  })
  assert.equal(ranged.has_more, true)

  const sim = await client.similar<TestCard>({
    system: "contentkit",
    type: "gallery",
    id: "g_1",
    offset: 0,
    limit: 1,
    facets_requested: ["tags"],
  })
  assert.equal(sim.total, 5)
  assert.equal(sim.has_more, true)
  assert.equal(sim.items[0]?.reason, "co_engaged")
  assert.equal(sim.items[0]?.card?.slug, "nebula")

  assert.equal(seenCalls.length, 4)
  assert.equal(seenCalls[0]?.url, "https://ui.example.com/v1/search")
  assert.deepEqual(seenCalls[0]?.body, {
    sort: "numeric:pages:desc",
    offset: 24,
    limit: 12,
    facets_requested: ["rating", "tags"],
    filter: { id_in: ["ULID_AbCdEf", "ULID_XyZ123"] },
  })
  assert.equal(seenCalls[1]?.url, "https://ui.example.com/v1/rankings")
  assert.equal(seenCalls[1]?.body.all_time, true)
  assert.equal(seenCalls[2]?.body.from, "2025-01-01T00:00:00Z")
  assert.equal(seenCalls[2]?.body.to, "2025-06-01T00:00:00Z")
  assert.equal(seenCalls[3]?.url, "https://ui.example.com/v1/similar")
  assert.equal(seenCalls[3]?.body.id, "g_1")
})

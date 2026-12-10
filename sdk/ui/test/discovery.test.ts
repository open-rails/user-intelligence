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

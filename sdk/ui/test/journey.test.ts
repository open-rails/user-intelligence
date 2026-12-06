import assert from "node:assert/strict"
import test from "node:test"
import { createJourneyTracker, type JourneyStorage } from "@openrails/user-intelligence-ui/journey"

interface RecordedCall {
  url: string
  init: RequestInit | undefined
  headers: Headers
  body: Record<string, unknown>
}

function makeMemoryStorage(): JourneyStorage & { data: Map<string, string> } {
  const data = new Map<string, string>()
  return {
    data,
    getItem: (key) => data.get(key) ?? null,
    setItem: (key, value) => {
      data.set(key, value)
    },
    removeItem: (key) => {
      data.delete(key)
    },
  }
}

function makeMockFetch(status = 202): {
  calls: RecordedCall[]
  fetch: typeof fetch
} {
  const calls: RecordedCall[] = []
  const mockFetch: typeof fetch = async (input, init) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url
    const headers = new Headers(init?.headers)
    const body = typeof init?.body === "string" ? (JSON.parse(init.body) as Record<string, unknown>) : {}
    calls.push({ url, init, headers, body })
    return new Response(null, { status })
  }
  return { calls, fetch: mockFetch }
}

test("createJourneyTracker persists visitor_id, resets on logout, and tracks all 4 browser events", async () => {
  const storage = makeMemoryStorage()
  const { calls, fetch: mockFetch } = makeMockFetch(202)
  let token: string | null = null

  const tracker = createJourneyTracker({
    baseUrl: "/api/journey/",
    storage,
    getAccessToken: () => token,
    fetch: mockFetch,
  })

  const visitorId = tracker.getVisitorId()
  assert.ok(visitorId.length >= 16)
  assert.equal(storage.data.get("openrails.journey.visitor_id"), visitorId)

  await tracker.trackPageView({
    path: "/pricing",
    signedIn: false,
    productKey: "pro",
    attribution: { source: "google", campaign: "launch" },
  })
  await tracker.trackCTA({
    cta: "start_trial",
    signedIn: false,
    productKey: "pro",
    priceId: "price_pro_monthly",
    properties: { location: "hero" },
  })
  await tracker.trackAuthStarted({
    trigger: "cta_gate",
    productKey: "pro",
    priceId: "price_pro_monthly",
  })

  token = "jwt-token-123"
  await tracker.trackAuthCompleted({
    method: "passkey",
    productKey: "pro",
    priceId: "price_pro_monthly",
  })

  assert.equal(calls.length, 4)
  for (const call of calls) {
    assert.equal(call.url, "/api/journey/events")
    assert.equal(call.init?.method, "POST")
    assert.equal(call.init?.keepalive, true)
    assert.equal(call.headers.get("Content-Type"), "application/json")
    assert.equal(call.body.visitor_id, visitorId)
  }

  assert.equal(calls[0]?.headers.get("Authorization"), null)
  assert.deepEqual(calls[0]?.body, {
    kind: "page_viewed",
    visitor_id: visitorId,
    signed_in: false,
    path: "/pricing",
    product_key: "pro",
    attribution: { source: "google", campaign: "launch" },
  })
  assert.deepEqual(calls[1]?.body, {
    kind: "cta_clicked",
    visitor_id: visitorId,
    signed_in: false,
    product_key: "pro",
    properties: { location: "hero", cta: "start_trial", price_id: "price_pro_monthly" },
  })
  assert.deepEqual(calls[2]?.body, {
    kind: "auth_started",
    visitor_id: visitorId,
    signed_in: false,
    product_key: "pro",
    properties: { trigger: "cta_gate", price_id: "price_pro_monthly" },
  })
  assert.equal(calls[3]?.headers.get("Authorization"), "Bearer jwt-token-123")
  assert.deepEqual(calls[3]?.body, {
    kind: "auth_completed",
    visitor_id: visitorId,
    signed_in: true,
    product_key: "pro",
    properties: { method: "passkey", price_id: "price_pro_monthly" },
  })

  // resetVisitor clears storage and generates a fresh visitor_id.
  tracker.resetVisitor()
  assert.equal(storage.data.get("openrails.journey.visitor_id"), undefined)
  const nextVisitorId = tracker.getVisitorId()
  assert.notEqual(nextVisitorId, visitorId)
})

test("createJourneyTracker identify sends authenticated POST /identify", async () => {
  const storage = makeMemoryStorage()
  const { calls, fetch: mockFetch } = makeMockFetch(204)
  const tracker = createJourneyTracker({
    baseUrl: "https://example.com/journey",
    storage,
    getAccessToken: async () => "tok-abc",
    fetch: mockFetch,
  })

  const ok = await tracker.identify()
  assert.equal(ok, true)
  assert.equal(calls.length, 1)
  assert.equal(calls[0]?.url, "https://example.com/journey/identify")
  assert.equal(calls[0]?.init?.keepalive, true)
  assert.equal(calls[0]?.headers.get("Authorization"), "Bearer tok-abc")
  assert.deepEqual(calls[0]?.body, { visitor_id: tracker.getVisitorId() })
})

test("createJourneyTracker falls back to in-memory storage and never throws on transport/token failures", async () => {
  const brokenStorage: JourneyStorage = {
    getItem() {
      throw new Error("SecurityError")
    },
    setItem() {
      throw new Error("QuotaExceededError")
    },
    removeItem() {
      throw new Error("SecurityError")
    },
  }
  const failingFetch: typeof fetch = async () => {
    throw new Error("network offline")
  }

  const tracker = createJourneyTracker({
    baseUrl: "/api/journey",
    storage: brokenStorage,
    getAccessToken: async () => {
      throw new Error("token failure")
    },
    fetch: failingFetch,
  })

  const v1 = tracker.getVisitorId()
  assert.equal(tracker.getVisitorId(), v1)
  await assert.doesNotReject(() => tracker.trackPageView({ path: "/", signedIn: false }))
  const ok = await tracker.identify()
  assert.equal(ok, false)
  tracker.resetVisitor()
  assert.notEqual(tracker.getVisitorId(), v1)
})

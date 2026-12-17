import assert from "node:assert/strict"
import test from "node:test"
import {
  DEFAULT_ANONYMOUS_ID_STORAGE_KEY,
  InboxError,
  UserIntelligenceError,
  createEmailAnalyticsClient,
  createEventTracker,
  createInboxClient,
  createPollsClient,
} from "@openrails/user-intelligence-ui/client"
import {
  createEventTracker as createEventTrackerSubpath,
  type EventStorage,
} from "@openrails/user-intelligence-ui/events"

interface RecordedCall {
  url: string
  method: string | undefined
  init: RequestInit | undefined
  headers: Headers
  body: Record<string, unknown> | undefined
}

function makeMemoryStorage(initial?: Record<string, string>): EventStorage & { data: Map<string, string> } {
  const data = new Map<string, string>(Object.entries(initial ?? {}))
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

function makeMockFetch(responder: (call: RecordedCall) => Response): {
  calls: RecordedCall[]
  fetch: typeof fetch
} {
  const calls: RecordedCall[] = []
  const mockFetch: typeof fetch = async (input, init) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url
    const headers = new Headers(init?.headers)
    const body = typeof init?.body === "string" ? (JSON.parse(init.body) as Record<string, unknown>) : undefined
    const call: RecordedCall = { url, method: init?.method, init, headers, body }
    calls.push(call)
    return responder(call)
  }
  return { calls, fetch: mockFetch }
}

test("createEventTracker generates, persists, migrates legacy visitor_id, and resets anonymous_id", () => {
  assert.equal(createEventTracker, createEventTrackerSubpath)
  assert.equal(UserIntelligenceError, InboxError)
  assert.equal(DEFAULT_ANONYMOUS_ID_STORAGE_KEY, "openrails.ui.anonymous_id")

  // Fresh storage generates and stores under "openrails.ui.anonymous_id".
  const freshStorage = makeMemoryStorage()
  const fresh = createEventTracker({ baseUrl: "/api/v1", storage: freshStorage })
  const firstId = fresh.getAnonymousId()
  assert.ok(firstId.length >= 16)
  assert.equal(fresh.getAnonymousId(), firstId)
  assert.equal(freshStorage.data.get("openrails.ui.anonymous_id"), firstId)

  // resetAnonymousId clears old ID and returns a freshly generated anonymous_id.
  const nextId = fresh.resetAnonymousId()
  assert.ok(nextId.length >= 16)
  assert.notEqual(nextId, firstId)
  assert.equal(fresh.getAnonymousId(), nextId)
  assert.equal(freshStorage.data.get("openrails.ui.anonymous_id"), nextId)

  // Transparent one-time fallback reads legacy "openrails.journey.visitor_id" and migrates it.
  const legacyId = "legacy-visitor-token-0123456789"
  const legacyStorage = makeMemoryStorage({ "openrails.journey.visitor_id": legacyId })
  const migrated = createEventTracker({ baseUrl: "/api/v1", storage: legacyStorage })
  assert.equal(migrated.getAnonymousId(), legacyId)
  assert.equal(legacyStorage.data.get("openrails.ui.anonymous_id"), legacyId)
  assert.equal(legacyStorage.data.get("openrails.journey.visitor_id"), undefined)

  // Resetting never resurrects legacy ID.
  const rotatedId = migrated.resetAnonymousId()
  assert.notEqual(rotatedId, legacyId)
  assert.equal(legacyStorage.data.get("openrails.ui.anonymous_id"), rotatedId)
})

test("createEventTracker defaults to localStorage and falls back to sessionStorage when localStorage throws", () => {
  const prevLocal = Object.getOwnPropertyDescriptor(globalThis, "localStorage")
  const prevSession = Object.getOwnPropertyDescriptor(globalThis, "sessionStorage")
  const restore = () => {
    if (prevLocal) Object.defineProperty(globalThis, "localStorage", prevLocal)
    else delete (globalThis as Record<string, unknown>).localStorage
    if (prevSession) Object.defineProperty(globalThis, "sessionStorage", prevSession)
    else delete (globalThis as Record<string, unknown>).sessionStorage
  }

  try {
    // 1. Prefers localStorage over sessionStorage when both are available.
    const local = makeMemoryStorage()
    const session = makeMemoryStorage()
    Object.defineProperty(globalThis, "localStorage", { value: local, configurable: true })
    Object.defineProperty(globalThis, "sessionStorage", { value: session, configurable: true })

    const trackerA = createEventTracker({ baseUrl: "/api/v1" })
    const trackerB = createEventTracker({ baseUrl: "/api/v1" })
    const id = trackerA.getAnonymousId()
    assert.equal(trackerB.getAnonymousId(), id)
    assert.equal(local.data.get("openrails.ui.anonymous_id"), id)
    assert.equal(session.data.get("openrails.ui.anonymous_id"), undefined)

    // 2. Falls back to sessionStorage when accessing localStorage throws SecurityError.
    Object.defineProperty(globalThis, "localStorage", {
      get() {
        throw new Error("SecurityError")
      },
      configurable: true,
    })
    const fallbackTracker = createEventTracker({ baseUrl: "/api/v1" })
    const fallbackId = fallbackTracker.getAnonymousId()
    assert.ok(fallbackId.length >= 16)
    assert.equal(session.data.get("openrails.ui.anonymous_id"), fallbackId)

    // 3. Falls back to sessionStorage when localStorage.setItem throws QuotaExceededError.
    const session2 = makeMemoryStorage()
    Object.defineProperty(globalThis, "localStorage", {
      value: {
        getItem: () => null,
        setItem: () => {
          throw new Error("QuotaExceededError")
        },
        removeItem: () => {},
      },
      configurable: true,
    })
    Object.defineProperty(globalThis, "sessionStorage", { value: session2, configurable: true })
    const quotaFallback = createEventTracker({ baseUrl: "/api/v1" })
    const quotaId = quotaFallback.getAnonymousId()
    assert.equal(session2.data.get("openrails.ui.anonymous_id"), quotaId)
  } finally {
    restore()
  }
})

test("createEventTracker track() sends attribution, search, and commerce fields with anonymous_id", async () => {
  const storage = makeMemoryStorage()
  let accessToken: string | null = null
  const { calls, fetch: mockFetch } = makeMockFetch((call) => {
    if (call.body?.event === "bad_event") {
      return Response.json(
        { error: { code: "invalid_request", message: "unknown event" }, accepted: 0, rejected: [{ index: 0, code: "invalid_request", message: "unknown event" }] },
        { status: 400 }
      )
    }
    return Response.json(
      {
        accepted: 1,
        rejected: [],
        id: "evt_01",
        occurred_at: "2026-12-09T12:00:00Z",
        events: [{ id: "evt_01", event: call.body?.event, occurred_at: "2026-12-09T12:00:00Z" }],
      },
      { status: 202 }
    )
  })

  const tracker = createEventTracker({
    baseUrl: "https://ui.example.com/v1/",
    storage,
    apiKey: "ui_ing_key_123",
    getAccessToken: () => accessToken,
    headers: { "X-UI-Expected-Scope": "site-main" },
    fetch: mockFetch,
  })

  const anonId = tracker.getAnonymousId()

  const result = await tracker.track({
    event: "content_viewed",
    item_id: "gal_42",
    request_id: "0193a6f2-0000-7000-8000-000000000999",
    position: 2,
    result_count: 24,
    value: 19.99,
    value_currency: "USD",
    idempotency_key: "view:gal_42:1",
    surface: "web",
    properties: { query: "sci-fi" },
  })

  assert.equal(result?.accepted, 1)
  assert.deepEqual(result?.rejected, [])
  assert.equal(result?.id, "evt_01")
  assert.equal(result?.events.length, 1)

  assert.equal(calls[0]?.url, "https://ui.example.com/v1/events")
  assert.equal(calls[0]?.method, "POST")
  assert.equal(calls[0]?.headers.get("Authorization"), "Bearer ui_ing_key_123")
  assert.equal(calls[0]?.headers.get("X-UI-Expected-Scope"), "site-main")
  assert.deepEqual(calls[0]?.body, {
    event: "content_viewed",
    anonymous_id: anonId,
    item_id: "gal_42",
    request_id: "0193a6f2-0000-7000-8000-000000000999",
    position: 2,
    result_count: 24,
    value: 19.99,
    value_currency: "USD",
    idempotency_key: "view:gal_42:1",
    surface: "web",
    properties: { query: "sci-fi" },
  })

  // Access token overrides apiKey.
  accessToken = "user_jwt_999"
  await tracker.track({ event: "content_favorited", item_id: "gal_42" })
  assert.equal(calls[1]?.headers.get("Authorization"), "Bearer user_jwt_999")

  // Non-2xx surfaces UserIntelligenceError (same constructor as InboxError).
  await assert.rejects(
    () => tracker.track({ event: "bad_event" }),
    (err: unknown) => {
      assert.ok(err instanceof UserIntelligenceError)
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 400)
      assert.equal(err.code, "invalid_request")
      assert.equal(err.message, "unknown event")
      return true
    }
  )
})

test("createEventTracker trackBatch() sends {events: [...]} and parses partial-failure {accepted, rejected, events}", async () => {
  const storage = makeMemoryStorage()
  const { calls, fetch: mockFetch } = makeMockFetch(() =>
    Response.json(
      {
        accepted: 2,
        rejected: [{ index: 1, code: "invalid_request", message: "invalid event name" }],
        events: [
          { id: "evt_a", event: "content_progress", occurred_at: "2026-12-09T12:00:00Z" },
          { id: "evt_c", event: "content_completed", occurred_at: "2026-12-09T12:01:00Z" },
        ],
      },
      { status: 202 }
    )
  )

  const tracker = createEventTracker({
    baseUrl: "https://ui.example.com/v1",
    storage,
    apiKey: "ui_ing_key_123",
    fetch: mockFetch,
  })
  const anonId = tracker.getAnonymousId()

  const batch = await tracker.trackBatch([
    { event: "content_progress", item_id: "gal_1", value: 0.5 },
    { event: "BAD EVENT!", item_id: "gal_2" },
    { event: "content_completed", item_id: "gal_1", value: 1.0 },
  ])

  assert.equal(calls[0]?.url, "https://ui.example.com/v1/events")
  assert.equal(calls[0]?.method, "POST")
  assert.deepEqual(calls[0]?.body, {
    events: [
      { event: "content_progress", anonymous_id: anonId, item_id: "gal_1", value: 0.5 },
      { event: "BAD EVENT!", anonymous_id: anonId, item_id: "gal_2" },
      { event: "content_completed", anonymous_id: anonId, item_id: "gal_1", value: 1.0 },
    ],
  })

  assert.equal(batch.accepted, 2)
  assert.deepEqual(batch.rejected, [{ index: 1, code: "invalid_request", message: "invalid event name" }])
  assert.equal(batch.events.length, 2)
  assert.equal(batch.events[0]?.id, "evt_a")
  assert.equal(batch.events[1]?.id, "evt_c")
})

test("createEventTracker funnel helpers use keepalive: true, flatten attribution, and swallow errors", async () => {
  const storage = makeMemoryStorage()
  const { calls, fetch: mockFetch } = makeMockFetch(() => new Response(null, { status: 202 }))
  let token: string | null = null

  const tracker = createEventTracker({
    baseUrl: "/api/v1/",
    storage,
    getAccessToken: () => token,
    fetch: mockFetch,
  })
  const anonId = tracker.getAnonymousId()

  await tracker.trackPageView({
    path: "/pricing",
    productKey: "pro",
    attribution: { source: "google", medium: "cpc", campaign: "launch", referrer: "https://google.com", affiliate: "partner_1" },
  })
  await tracker.trackCTA({
    cta: "start_trial",
    productKey: "pro",
    priceId: "price_pro_monthly",
    path: "/pricing",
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
  await tracker.trackCheckoutStarted({
    productKey: "pro",
    priceId: "price_pro_monthly",
    value: 9.99,
    valueCurrency: "USD",
    itemId: "plan_pro",
  })

  assert.equal(calls.length, 5)
  for (const call of calls) {
    assert.equal(call.url, "/api/v1/events")
    assert.equal(call.method, "POST")
    assert.equal(call.init?.keepalive, true)
    assert.equal(call.headers.get("Content-Type"), "application/json")
    assert.equal(call.body?.anonymous_id, anonId)
  }

  assert.equal(calls[0]?.headers.get("Authorization"), null)
  assert.deepEqual(calls[0]?.body, {
    event: "page_viewed",
    anonymous_id: anonId,
    path: "/pricing",
    product_key: "pro",
    utm_source: "google",
    utm_medium: "cpc",
    utm_campaign: "launch",
    referrer: "https://google.com",
    affiliate: "partner_1",
  })
  assert.deepEqual(calls[1]?.body, {
    event: "cta_clicked",
    anonymous_id: anonId,
    path: "/pricing",
    product_key: "pro",
    properties: { location: "hero", cta: "start_trial", price_id: "price_pro_monthly" },
  })
  assert.deepEqual(calls[2]?.body, {
    event: "auth_started",
    anonymous_id: anonId,
    product_key: "pro",
    properties: { trigger: "cta_gate", price_id: "price_pro_monthly" },
  })
  assert.equal(calls[3]?.headers.get("Authorization"), "Bearer jwt-token-123")
  assert.deepEqual(calls[3]?.body, {
    event: "auth_completed",
    anonymous_id: anonId,
    product_key: "pro",
    properties: { method: "passkey", price_id: "price_pro_monthly" },
  })
  assert.deepEqual(calls[4]?.body, {
    event: "checkout_started",
    anonymous_id: anonId,
    item_id: "plan_pro",
    product_key: "pro",
    value: 9.99,
    value_currency: "USD",
    properties: { price_id: "price_pro_monthly" },
  })

  // Broken storage, failing token provider, and offline network never throw on convenience helpers.
  const brokenStorage: EventStorage = {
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
  const offlineTracker = createEventTracker({
    baseUrl: "/api/v1",
    storage: brokenStorage,
    getAccessToken: async () => {
      throw new Error("token failure")
    },
    fetch: async () => {
      throw new Error("network offline")
    },
  })

  const memId = offlineTracker.getAnonymousId()
  assert.equal(offlineTracker.getAnonymousId(), memId)
  await assert.doesNotReject(() => offlineTracker.trackPageView({ path: "/" }))
  await assert.doesNotReject(() => offlineTracker.trackCTA({ cta: "hero" }))
  await assert.doesNotReject(() => offlineTracker.trackAuthStarted({ trigger: "paywall" }))
  await assert.doesNotReject(() => offlineTracker.trackAuthCompleted({ method: "oauth" }))
  await assert.doesNotReject(() => offlineTracker.trackCheckoutStarted({ productKey: "pro" }))
  assert.notEqual(offlineTracker.resetAnonymousId(), memId)
})

test("createEventTracker identify() sends POST /identify with {anonymous_id}", async () => {
  const storage = makeMemoryStorage()
  const { calls, fetch: mockFetch } = makeMockFetch(() => Response.json({ backfilled: 3 }, { status: 200 }))
  const tracker = createEventTracker({
    baseUrl: "https://example.com/v1",
    storage,
    getAccessToken: async () => "tok-abc",
    fetch: mockFetch,
  })

  const anonId = tracker.getAnonymousId()
  const res = await tracker.identify()
  assert.deepEqual(res, { backfilled: 3 })
  assert.equal(calls.length, 1)
  assert.equal(calls[0]?.url, "https://example.com/v1/identify")
  assert.equal(calls[0]?.method, "POST")
  assert.equal(calls[0]?.init?.keepalive, true)
  assert.equal(calls[0]?.headers.get("Authorization"), "Bearer tok-abc")
  assert.deepEqual(calls[0]?.body, { anonymous_id: anonId })

  // 204 No Content (embedded behavior.Handler) resolves cleanly as undefined.
  const embeddedTracker = createEventTracker({
    baseUrl: "/api/v1",
    storage,
    getAccessToken: () => "tok-embedded",
    fetch: async () => new Response(null, { status: 204 }),
  })
  assert.equal(await embeddedTracker.identify(), undefined)
})

test("unified apiKey, getAccessToken, and headers options work across inbox, polls, analytics, and events clients", async () => {
  const { calls, fetch: mockFetch } = makeMockFetch((call) => {
    if (call.url.includes("/questions")) {
      return Response.json({ items: [], next_cursor: "", has_more: false }, { status: 200 })
    }
    if (call.url.includes("/summary")) {
      return Response.json(
        {
          scope: "site-main",
          attribution_enabled: false,
          attribution_window_seconds: 0,
          totals: {},
          categories: [],
          recent_failures: [],
        },
        { status: 200 }
      )
    }
    if (call.url.includes("/me/notifications")) {
      return Response.json({ items: [], next_cursor: "", has_more: false }, { status: 200 })
    }
    return Response.json({ accepted: 1, rejected: [], events: [] }, { status: 202 })
  })

  const inbox = createInboxClient({
    baseUrl: "https://ui.example.com/v1/inbox",
    apiKey: "ui_svc_1",
    headers: { "X-UI-User-Id": "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f" },
    fetch: mockFetch,
  })
  await inbox.list()
  assert.equal(calls[0]?.headers.get("Authorization"), "Bearer ui_svc_1")
  assert.equal(calls[0]?.headers.get("X-UI-User-Id"), "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f")

  const polls = createPollsClient({
    baseUrl: "https://ui.example.com/v1/polls",
    apiKey: "ui_ing_1",
    getAnonymousId: () => "anon_poll_1234567890",
    fetch: mockFetch,
  })
  await polls.listQuestions()
  assert.equal(calls[1]?.headers.get("Authorization"), "Bearer ui_ing_1")
  assert.equal(calls[1]?.headers.get("X-Anonymous-Id"), "anon_poll_1234567890")

  const analytics = createEmailAnalyticsClient({
    baseUrl: "https://ui.example.com/v1/outreach",
    apiKey: "ui_adm_1",
    fetch: mockFetch,
  })
  await analytics.getSummary()
  assert.equal(calls[2]?.headers.get("Authorization"), "Bearer ui_adm_1")

  const events = createEventTracker({
    baseUrl: "https://ui.example.com/v1",
    storage: makeMemoryStorage(),
    apiKey: "ui_ing_2",
    headers: { "X-UI-Expected-Scope": "site-main" },
    fetch: mockFetch,
  })
  await events.trackPageView({ path: "/pricing" })
  assert.equal(calls[3]?.headers.get("Authorization"), "Bearer ui_ing_2")
  assert.equal(calls[3]?.headers.get("X-UI-Expected-Scope"), "site-main")
})

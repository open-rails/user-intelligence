import assert from "node:assert/strict"
import test from "node:test"
import {
  InboxError,
  UserIntelligenceError,
  createBehaviorClient,
  createEmailAnalyticsClient,
  createInboxClient,
  createJourneyTracker,
  createPollsClient,
} from "@openrails/user-intelligence-ui/client"
import { createBehaviorClient as createBehaviorSubpath } from "@openrails/user-intelligence-ui/behavior"

interface RecordedCall {
  url: string
  method: string | undefined
  headers: Headers
  body: Record<string, unknown> | undefined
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
    const call: RecordedCall = { url, method: init?.method, headers, body }
    calls.push(call)
    return responder(call)
  }
  return { calls, fetch: mockFetch }
}

test("createBehaviorClient records single and batch events, identifies visitors, and throws UserIntelligenceError", async () => {
  assert.equal(createBehaviorClient, createBehaviorSubpath)
  assert.equal(UserIntelligenceError, InboxError)

  let accessToken: string | null = null
  const { calls, fetch: mockFetch } = makeMockFetch((call) => {
    if (call.url.endsWith("/behavior/identify")) {
      return Response.json({ backfilled: 2 }, { status: 200 })
    }
    if (call.body && "fail" in call.body) {
      return Response.json(
        { error: { code: "invalid_request", message: "bad event" } },
        { status: 400 }
      )
    }
    return Response.json(
      { id: "evt_1", occurred_at: "2026-12-09T00:00:00Z", events: [{ id: "evt_1" }] },
      { status: 202 }
    )
  })

  const client = createBehaviorClient({
    baseUrl: "https://ui.example.com/v1/",
    apiKey: "ui_ing_key_123",
    getAccessToken: () => accessToken,
    headers: { "X-UI-Expected-Scope": "site-main" },
    fetch: mockFetch,
  })

  // Single event falls back to apiKey when getAccessToken returns null.
  const single = await client.record({
    kind: "content_viewed",
    visitor_id: "vis_0123456789abcdef",
    subject: { system: "contentkit", type: "post", id: "post_1" },
    surface: "web",
  })
  assert.equal(single.id, "evt_1")
  assert.equal(calls[0]?.url, "https://ui.example.com/v1/behavior/events")
  assert.equal(calls[0]?.method, "POST")
  assert.equal(calls[0]?.headers.get("Authorization"), "Bearer ui_ing_key_123")
  assert.equal(calls[0]?.headers.get("X-UI-Expected-Scope"), "site-main")
  assert.equal(calls[0]?.body?.kind, "content_viewed")

  // Batch array wraps payload as { events: [...] } and getAccessToken overrides apiKey.
  accessToken = "user_jwt_999"
  await client.record([
    { kind: "content_progress", value: 0.5 },
    { kind: "content_completed", value: 1.0 },
  ])
  assert.equal(calls[1]?.headers.get("Authorization"), "Bearer user_jwt_999")
  assert.deepEqual(calls[1]?.body, {
    events: [
      { kind: "content_progress", value: 0.5 },
      { kind: "content_completed", value: 1.0 },
    ],
  })

  // Identify posts visitor_id to /behavior/identify.
  await client.identify("vis_0123456789abcdef")
  assert.equal(calls[2]?.url, "https://ui.example.com/v1/behavior/identify")
  assert.deepEqual(calls[2]?.body, { visitor_id: "vis_0123456789abcdef" })

  // Non-2xx surfaces UserIntelligenceError (same constructor as InboxError).
  await assert.rejects(
    () => client.record({ kind: "bad", properties: {}, ...({ fail: true } as Record<string, unknown>) }),
    (err: unknown) => {
      assert.ok(err instanceof UserIntelligenceError)
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 400)
      assert.equal(err.code, "invalid_request")
      assert.equal(err.message, "bad event")
      return true
    }
  )
})

test("unified apiKey, getAccessToken, and headers options work across inbox, polls, analytics, and journey clients", async () => {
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
      return Response.json({ items: [], next_cursor: "" }, { status: 200 })
    }
    return Response.json({ id: "j_1", occurred_at: "2026-12-09T00:00:00Z" }, { status: 202 })
  })

  // InboxClient accepts apiKey and getAccessToken.
  const inbox = createInboxClient({
    baseUrl: "https://ui.example.com/v1/inbox",
    apiKey: "ui_svc_1",
    headers: { "X-UI-User-Id": "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f" },
    fetch: mockFetch,
  })
  await inbox.list()
  assert.equal(calls[0]?.headers.get("Authorization"), "Bearer ui_svc_1")
  assert.equal(calls[0]?.headers.get("X-UI-User-Id"), "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f")

  // PollsClient with apiKey (ingest) still sends X-Anonymous-Id for anonymous visitors.
  const polls = createPollsClient({
    baseUrl: "https://ui.example.com/v1/polls",
    apiKey: "ui_ing_1",
    getVisitorId: () => "vis_anon_poll_12345",
    fetch: mockFetch,
  })
  await polls.listQuestions()
  assert.equal(calls[1]?.headers.get("Authorization"), "Bearer ui_ing_1")
  assert.equal(calls[1]?.headers.get("X-Anonymous-Id"), "vis_anon_poll_12345")

  // EmailAnalyticsClient accepts apiKey.
  const analytics = createEmailAnalyticsClient({
    baseUrl: "https://ui.example.com/v1/outbox",
    apiKey: "ui_adm_1",
    fetch: mockFetch,
  })
  await analytics.getSummary()
  assert.equal(calls[2]?.headers.get("Authorization"), "Bearer ui_adm_1")

  // JourneyTracker accepts apiKey and custom headers.
  const journey = createJourneyTracker({
    baseUrl: "https://ui.example.com/v1/journey",
    apiKey: "ui_ing_2",
    headers: { "X-UI-Expected-Scope": "site-main" },
    fetch: mockFetch,
  })
  await journey.trackPageView({ path: "/pricing", signedIn: false })
  assert.equal(calls[3]?.headers.get("Authorization"), "Bearer ui_ing_2")
  assert.equal(calls[3]?.headers.get("X-UI-Expected-Scope"), "site-main")
})

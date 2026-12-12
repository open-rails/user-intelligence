import assert from "node:assert/strict"
import test from "node:test"
import { InboxError } from "@openrails/user-intelligence-ui/client"
import {
  createFunnelsAdminClient,
  type EvaluatedFunnel,
  type FunnelDefinition,
  type JourneySummaryResponse,
} from "@openrails/user-intelligence-ui/funnels"

interface RecordedCall {
  url: string
  method: string | undefined
  headers: Headers
  body: Record<string, unknown> | undefined
}

const sampleFunnel: FunnelDefinition = {
  id: "0193a6f2-0000-7000-8000-000000000201",
  scope: "site-main",
  slug: "subscribe-upgrade",
  name: "Subscribe Upgrade Funnel",
  description: "Pricing to paid",
  window_seconds: 86400,
  steps: [
    { name: "Pricing Viewed", event: "page_viewed", path: "/subscribe*" },
    { name: "Upgrade Clicked", event: "cta_clicked", cta: "subscribe_upgrade" },
    { name: "Checkout Paid", event: "checkout_paid" },
  ],
  created_at: "2026-12-08T00:00:00Z",
  updated_at: "2026-12-08T00:00:00Z",
}

const sampleSummary: JourneySummaryResponse = {
  range: "7d",
  from: "2026-12-04T00:00:00Z",
  to: "2026-12-11T00:00:00Z",
  funnel: {
    steps: [
      { kind: "page_viewed", actors: 100, step_conversion: 1, overall_conversion: 1 },
      { kind: "cta_clicked", actors: 40, step_conversion: 0.4, overall_conversion: 0.4 },
      { kind: "auth_completed", actors: 25, step_conversion: 0.625, overall_conversion: 0.25 },
      { kind: "checkout_created", actors: 15, step_conversion: 0.6, overall_conversion: 0.15 },
      { kind: "checkout_paid", actors: 10, step_conversion: 0.6667, overall_conversion: 0.1 },
    ],
  },
  dropoff_reasons: [{ reason: "pre_checkout_bounce", actors: 60, share: 0.6 }],
  high_intent_non_buyers: [
    {
      user_id: "0193a6f2-0000-7000-8000-000000000009",
      highest_step: "checkout_created",
      dropoff_reason: "checkout_not_opened",
      intent_count: 3,
      last_seen_at: "2026-12-10T12:00:00Z",
    },
  ],
}

const sampleEvaluation: EvaluatedFunnel = {
  slug: "subscribe-upgrade",
  name: "Subscribe Upgrade Funnel",
  window_seconds: 86400,
  steps: [
    {
      index: 0,
      name: "Pricing Viewed",
      event: "page_viewed",
      actors: 100,
      from_prev_rate: 1,
      overall_rate: 1,
      dropoff_count: 0,
      dropoff_rate: 0,
    },
    {
      index: 1,
      name: "Checkout Paid",
      event: "checkout_paid",
      actors: 10,
      from_prev_rate: 0.1,
      overall_rate: 0.1,
      dropoff_count: 90,
      dropoff_rate: 0.9,
    },
  ],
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

test("createFunnelsAdminClient queries summary, manages funnels CRUD, evaluates saved and inline funnels", async () => {
  const { calls, fetch: mockFetch } = makeMockFetch((call) => {
    if (call.method === "GET" && call.url.includes("/summary")) {
      return Response.json(sampleSummary, { status: 200 })
    }
    if (call.method === "GET" && call.url.endsWith("/funnels")) {
      return Response.json({ funnels: [sampleFunnel] }, { status: 200 })
    }
    if (call.method === "DELETE") {
      return new Response(null, { status: 204 })
    }
    if (call.url.includes("/evaluate")) {
      return Response.json(sampleEvaluation, { status: 200 })
    }
    return Response.json(sampleFunnel, { status: 200 })
  })

  const client = createFunnelsAdminClient({
    baseUrl: "/api/admin/journey/",
    getAccessToken: () => "staff-jwt",
    fetch: mockFetch,
  })

  let refreshes = 0
  const unsub = client.subscribe(() => {
    refreshes += 1
  })
  client.refresh()
  assert.equal(refreshes, 1)
  unsub()
  client.refresh()
  assert.equal(refreshes, 1)

  const summary = await client.getSummary({
    range: "30d",
    country: "US",
    source: "google",
    signedIn: true,
    minIntentEvents: 2,
    limit: 20,
  })
  assert.equal(summary.funnel.steps.length, 5)
  assert.equal(
    calls[0]?.url,
    "/api/admin/journey/summary?range=30d&country=US&source=google&signed_in=true&min_intent_events=2&limit=20"
  )
  assert.equal(calls[0]?.headers.get("Authorization"), "Bearer staff-jwt")

  const funnels = await client.listFunnels()
  assert.equal(funnels.length, 1)
  assert.equal(funnels[0]?.slug, "subscribe-upgrade")
  assert.equal(calls[1]?.url, "/api/admin/journey/funnels")

  const loaded = await client.getFunnel("subscribe-upgrade")
  assert.equal(loaded.name, "Subscribe Upgrade Funnel")
  assert.equal(calls[2]?.url, "/api/admin/journey/funnels/subscribe-upgrade")

  const saved = await client.saveFunnel("subscribe-upgrade", {
    name: "Subscribe Upgrade Funnel",
    description: "Pricing to paid",
    window_seconds: 86400,
    steps: sampleFunnel.steps,
  })
  assert.equal(saved.slug, "subscribe-upgrade")
  assert.equal(calls[3]?.method, "PUT")
  assert.equal(calls[3]?.url, "/api/admin/journey/funnels/subscribe-upgrade")
  assert.equal(calls[3]?.headers.get("Content-Type"), "application/json")

  const evalSaved = await client.evaluateSavedFunnel("subscribe-upgrade", {
    range: "24h",
    grain: "hour",
    windowSeconds: 3600,
  })
  assert.equal(evalSaved.steps.length, 2)
  assert.equal(
    calls[4]?.url,
    "/api/admin/journey/funnels/subscribe-upgrade/evaluate?range=24h&grain=hour&window_seconds=3600"
  )

  const evalInline = await client.evaluateFunnel({
    range: "7d",
    steps: [
      { name: "Pricing", event: "page_viewed" },
      { name: "Paid", event: "checkout_paid" },
    ],
  })
  assert.equal(evalInline.steps[1]?.actors, 10)
  assert.equal(calls[5]?.method, "POST")
  assert.equal(calls[5]?.url, "/api/admin/journey/funnels/evaluate")

  await client.deleteFunnel("subscribe-upgrade")
  assert.equal(calls[6]?.method, "DELETE")
  assert.equal(calls[6]?.url, "/api/admin/journey/funnels/subscribe-upgrade")
})

test("createFunnelsAdminClient maps HTTP, invalid JSON, and network failures to InboxError", async () => {
  const forbiddenClient = createFunnelsAdminClient({
    baseUrl: "/api/admin/journey",
    fetch: async () => Response.json({ error: { code: "forbidden", message: "operator write access required" } }, { status: 403 }),
  })
  await assert.rejects(
    () => forbiddenClient.deleteFunnel("subscribe-upgrade"),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 403)
      assert.equal(err.code, "forbidden")
      assert.equal(err.message, "operator write access required")
      return true
    }
  )

  const offlineClient = createFunnelsAdminClient({
    baseUrl: "/api/admin/journey",
    fetch: async () => {
      throw new TypeError("Failed to fetch")
    },
  })
  await assert.rejects(
    () => offlineClient.getSummary({ range: "7d" }),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 0)
      assert.equal(err.code, "network_error")
      return true
    }
  )

  const badJsonClient = createFunnelsAdminClient({
    baseUrl: "/api/admin/journey",
    fetch: async () => new Response("<html>bad gateway</html>", { status: 200 }),
  })
  await assert.rejects(
    () => badJsonClient.listFunnels(),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 200)
      assert.equal(err.code, "invalid_response")
      return true
    }
  )
})

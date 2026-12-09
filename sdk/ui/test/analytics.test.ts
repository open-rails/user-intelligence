import assert from "node:assert/strict"
import test from "node:test"
import { InboxError } from "@openrails/user-intelligence-ui/client"
import {
  createEmailAnalyticsClient,
  type DeliveryPage,
  type EmailAnalyticsSummary,
} from "@openrails/user-intelligence-ui/analytics"

interface RecordedCall {
  url: string
  method: string | undefined
  headers: Headers
}

const sampleSummary: EmailAnalyticsSummary = {
  scope: "site-main",
  since: "2026-11-08T00:00:00Z",
  attribution_enabled: true,
  attribution_window_seconds: 1209600,
  totals: {
    queued: 1,
    sending: 0,
    sent: 10,
    failed: 2,
    unique_users: 8,
    trackable_sent: 8,
    opened: 6,
    total_opens: 9,
    open_rate: 0.75,
    clicked: 4,
    total_clicks: 5,
    click_rate: 0.5,
    converted: 3,
    converted_after_click: 2,
    conversion_rate: 0.375,
    attributed_revenue: { USD: 59.97 },
    holdout_users: 2,
    holdout_converted: 0,
    holdout_conversion_rate: 0,
    holdout_revenue: { USD: 0 },
    incremental_conversion_lift: 0.375,
    incremental_revenue_per_user: { USD: 7.49625 },
  },
  categories: [
    {
      category: "openrails.payment_method_failed",
      channel: "email",
      queued: 0,
      sending: 0,
      sent: 8,
      failed: 2,
      unique_users: 8,
      trackable_sent: 8,
      opened: 6,
      total_opens: 9,
      open_rate: 0.75,
      clicked: 4,
      total_clicks: 5,
      click_rate: 0.5,
      converted: 3,
      converted_after_click: 2,
      conversion_rate: 0.375,
    },
  ],
  recent_failures: [
    {
      category: "openrails.payment_method_failed",
      channel: "email",
      error: "message: destination refused: rejected",
      count: 2,
      last_failed_at: "2026-12-07T00:00:00Z",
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
    const call: RecordedCall = { url, method: init?.method, headers }
    calls.push(call)
    return responder(call)
  }
  return { calls, fetch: mockFetch }
}

test("createEmailAnalyticsClient queries summary with filters, headers, and refresh subscribers", async () => {
  let token: string | null = "staff-jwt"
  const { calls, fetch: mockFetch } = makeMockFetch(() => Response.json(sampleSummary, { status: 200 }))

  const client = createEmailAnalyticsClient({
    baseUrl: "/api/admin/email-analytics/",
    getAccessToken: () => token,
    headers: { "X-Tenant": "site-main" },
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
    channel: "email",
    category: "openrails.payment_method_failed",
    attributionWindowDays: 14,
    conversionEvents: ["checkout_paid", "subscription_renewed"],
    recentFailuresLimit: 5,
  })

  assert.equal(summary.scope, "site-main")
  assert.equal(summary.totals.converted, 3)
  assert.equal(summary.totals.attributed_revenue?.USD, 59.97)
  assert.equal(summary.totals.holdout_users, 2)
  assert.equal(summary.totals.incremental_conversion_lift, 0.375)
  assert.equal(summary.totals.incremental_revenue_per_user?.USD, 7.49625)
  assert.equal(summary.categories.length, 1)
  assert.equal(calls.length, 1)
  assert.equal(calls[0]?.method, "GET")
  assert.equal(
    calls[0]?.url,
    "/api/admin/email-analytics/summary?range=30d&channel=email&category=openrails.payment_method_failed&attribution_window_days=14&conversion_events=checkout_paid%2Csubscription_renewed&recent_failures_limit=5"
  )
  assert.equal(calls[0]?.headers.get("Authorization"), "Bearer staff-jwt")
  assert.equal(calls[0]?.headers.get("X-Tenant"), "site-main")
  assert.equal(calls[0]?.headers.get("Accept"), "application/json")

  token = null
  await client.getSummary({ since: "2026-12-01T00:00:00Z", before: "2026-12-08T00:00:00Z" })
  assert.equal(
    calls[1]?.url,
    "/api/admin/email-analytics/summary?since=2026-12-01T00%3A00%3A00Z&before=2026-12-08T00%3A00%3A00Z"
  )
  assert.equal(calls[1]?.headers.get("Authorization"), null)
})

test("createEmailAnalyticsClient maps HTTP errors and network failures to InboxError", async () => {
  const { fetch: forbiddenFetch } = makeMockFetch(() =>
    Response.json({ error: { code: "forbidden", message: "operator access required" } }, { status: 403 })
  )
  const forbiddenClient = createEmailAnalyticsClient({ baseUrl: "/api/admin/email-analytics", fetch: forbiddenFetch })

  await assert.rejects(
    () => forbiddenClient.getSummary({ range: "7d" }),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 403)
      assert.equal(err.code, "forbidden")
      return true
    }
  )

  const offlineClient = createEmailAnalyticsClient({
    baseUrl: "/api/admin/email-analytics",
    fetch: async () => {
      throw new TypeError("Failed to fetch")
    },
  })
  await assert.rejects(
    () => offlineClient.getSummary(),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 0)
      assert.equal(err.code, "network_error")
      return true
    }
  )

  const htmlClient = createEmailAnalyticsClient({
    baseUrl: "/api/admin/email-analytics",
    fetch: async () => new Response("<html>gateway</html>", { status: 200 }),
  })
  await assert.rejects(
    () => htmlClient.getSummary(),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 200)
      assert.equal(err.code, "invalid_response")
      return true
    }
  )

  const badTokenClient = createEmailAnalyticsClient({
    baseUrl: "/api/admin/email-analytics",
    getAccessToken: async () => {
      throw new Error("auth provider offline")
    },
    fetch: async () => Response.json(sampleSummary),
  })
  await assert.rejects(
    () => badTokenClient.getSummary(),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 0)
      assert.equal(err.message, "auth provider offline")
      return true
    }
  )
})

test("createEmailAnalyticsClient lists cursor-paginated outreach deliveries", async () => {
  const samplePage: DeliveryPage = {
    items: [
      {
        id: "0193a6f2-0000-7000-8000-000000000101",
        user_id: "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f",
        channel: "discord_dm",
        category: "reengagement.weekly",
        classification: "outreach",
        sensitive: false,
        status: "sent",
        attempts: 1,
        open_count: 0,
        click_count: 0,
        created_at: "2026-12-08T10:00:00Z",
      },
    ],
    next_cursor: "cur_page_2",
    has_more: true,
  }
  const { calls, fetch: mockFetch } = makeMockFetch(() => Response.json(samplePage, { status: 200 }))
  const client = createEmailAnalyticsClient({
    baseUrl: "https://ui.example.com/v1/outreach/",
    apiKey: "ui_adm_1",
    fetch: mockFetch,
  })

  const page = await client.listDeliveries({
    userId: "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f",
    channel: "discord_dm",
    category: "reengagement.weekly",
    status: "sent",
    limit: 25,
    cursor: "cur_page_1",
  })

  assert.equal(page.items.length, 1)
  assert.equal(page.items[0]?.channel, "discord_dm")
  assert.equal(page.next_cursor, "cur_page_2")
  assert.equal(page.has_more, true)
  assert.equal(
    calls[0]?.url,
    "https://ui.example.com/v1/outreach/deliveries?user_id=4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f&channel=discord_dm&category=reengagement.weekly&status=sent&limit=25&cursor=cur_page_1"
  )
  assert.equal(calls[0]?.headers.get("Authorization"), "Bearer ui_adm_1")
})

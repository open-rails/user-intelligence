import { randomUUID } from "node:crypto"
import { expect, test, type APIRequestContext, type Page } from "@playwright/test"

async function signIn(page: Page, user: string) {
  await page.evaluate((id) => window.uii.signIn(id), user)
  await expect(page.getByTestId("session-user")).toHaveText(user)
}

async function seedBehaviorEvent(
  request: APIRequestContext,
  payload: {
    event: string
    user_id?: string
    anonymous_id?: string
    item_id?: string
    surface?: string
    request_id?: string
    position?: number
    result_count?: number
    occurred_at?: string
    properties?: Record<string, unknown>
  }
) {
  const res = await request.post("/__fixture/journey-event", { data: payload })
  expect(res.status(), await res.text()).toBe(204)
}

test("SearchAndEventsDashboard renders search KPIs, top & zero-result queries, event usage, range switching, and auth states", async ({
  page,
  request,
}) => {
  const pageErrors: string[] = []
  const operatorConsoleErrors: string[] = []
  let operatorSignedIn = false
  page.on("console", (msg) => {
    if (operatorSignedIn && msg.type() === "error") operatorConsoleErrors.push(msg.text())
  })
  page.on("pageerror", (err) => {
    pageErrors.push(err.message)
  })

  // Capture baseline event counts in case sibling E2E specs already seeded events into the shared fixture scope.
  const baselineRes = await request.get("/api/admin/search-analytics/events/summary?range=30d", {
    headers: { Authorization: "Bearer operator" },
  })
  expect(baselineRes.status(), await baselineRes.text()).toBe(200)
  const baselineEvents = (await baselineRes.json()) as {
    total_events: number
    unique_subjects: number
    unique_users: number
    unique_anonymous: number
  }

  const alice = randomUUID()
  const bob = randomUUID()
  const anonA = `vis_${randomUUID().replace(/-/g, "")}`
  const anonB = `vis_${randomUUID().replace(/-/g, "")}`
  const now = Date.now()
  const ts = (offsetMs: number) => new Date(now + offsetMs).toISOString()

  // Seed 4 searches + 2 attributed clicks + 1 favorite:
  // - req_1 ("mecha", results=10): clicked at position 1
  // - req_2 ("fantasy", results=5): clicked at position 2
  // - req_3 ("  Rare OVA ", results=0): no click
  // - req_4 ("rare ova", results=0): no click
  await seedBehaviorEvent(request, {
    event: "search_performed",
    user_id: alice,
    surface: "e2e_search",
    request_id: "e2e_req_1",
    result_count: 10,
    occurred_at: ts(-30 * 60_000),
    properties: { query: "mecha" },
  })
  await seedBehaviorEvent(request, {
    event: "content_viewed",
    user_id: alice,
    item_id: "item_1",
    surface: "e2e_search",
    request_id: "e2e_req_1",
    position: 1,
    occurred_at: ts(-29 * 60_000),
  })
  await seedBehaviorEvent(request, {
    event: "search_performed",
    user_id: bob,
    surface: "e2e_search",
    request_id: "e2e_req_2",
    result_count: 5,
    occurred_at: ts(-20 * 60_000),
    properties: { query: "fantasy" },
  })
  await seedBehaviorEvent(request, {
    event: "content_viewed",
    user_id: bob,
    item_id: "item_2",
    surface: "e2e_search",
    request_id: "e2e_req_2",
    position: 2,
    occurred_at: ts(-19 * 60_000),
  })
  await seedBehaviorEvent(request, {
    event: "search_performed",
    anonymous_id: anonA,
    surface: "e2e_search",
    request_id: "e2e_req_3",
    result_count: 0,
    occurred_at: ts(-15 * 60_000),
    properties: { query: "  Rare OVA " },
  })
  await seedBehaviorEvent(request, {
    event: "search_performed",
    anonymous_id: anonB,
    surface: "e2e_search",
    request_id: "e2e_req_4",
    result_count: 0,
    occurred_at: ts(-10 * 60_000),
    properties: { query: "rare ova" },
  })
  await seedBehaviorEvent(request, {
    event: "content_favorited",
    user_id: alice,
    item_id: "item_1",
    surface: "e2e_web",
    occurred_at: ts(-5 * 60_000),
  })

  // Unauthenticated view shows operator sign-in message.
  await page.goto("/?search-and-events")
  const root = page.getByTestId("search-and-events")
  await expect(root).toContainText("Sign in as an operator to view search and event analytics.")

  // Non-operator user sees 403 forbidden message.
  await signIn(page, alice)
  await expect(root).toContainText("Operator permissions are required to view search and event analytics.")

  // Operator loads the full dashboard.
  operatorSignedIn = true
  await signIn(page, "operator")

  const searchKpis = root.locator('[data-uii="search-analytics-kpis"]')
  await expect(searchKpis.locator('[data-kpi="total_searches"]')).toContainText("4")
  await expect(searchKpis.locator('[data-kpi="zero_result_rate"]')).toContainText("50.0%")
  await expect(searchKpis.locator('[data-kpi="click_through_rate"]')).toContainText("50.0%")
  await expect(searchKpis.locator('[data-kpi="average_click_position"]')).toContainText("1.50")
  await expect(searchKpis.locator('[data-kpi="mrr"]')).toContainText("0.375")

  // Top Search Queries table shows normalized queries with counts and CTR.
  const topQueries = root.locator('[data-uii="search-top-queries"]')
  await expect(topQueries.locator('[data-uii="search-top-query-row"][data-query="rare ova"]')).toContainText("2")
  await expect(topQueries.locator('[data-uii="search-top-query-row"][data-query="mecha"]')).toContainText("100.0%")
  await expect(topQueries.locator('[data-uii="search-top-query-row"][data-query="fantasy"]')).toContainText("100.0%")

  // Top Zero-Result Queries table shows "rare ova".
  const noResults = root.locator('[data-uii="search-no-result-queries"]')
  await expect(noResults.locator('[data-uii="search-no-result-row"][data-query="rare ova"]')).toContainText("2")

  // Event Usage KPI strip shows exact delta over baseline totals & subject split.
  const eventKpis = root.locator('[data-uii="event-usage-kpis"]')
  await expect(eventKpis.locator('[data-kpi="total_events"]')).toContainText(
    String(baselineEvents.total_events + 7)
  )
  await expect(eventKpis.locator('[data-kpi="unique_subjects"]')).toContainText(
    String(baselineEvents.unique_subjects + 4)
  )
  await expect(eventKpis.locator('[data-kpi="unique_users"]')).toContainText(
    String(baselineEvents.unique_users + 2)
  )
  await expect(eventKpis.locator('[data-kpi="unique_anonymous"]')).toContainText(
    String(baselineEvents.unique_anonymous + 2)
  )

  // Daily volume, By Event Kind, and By Surface tables are populated.
  await expect(root.locator('[data-uii="event-usage-daily-row"]').first()).toBeVisible()
  await expect(root.locator('[data-uii="event-usage-kind-row"][data-kind="search_performed"]')).toContainText("4")
  await expect(root.locator('[data-uii="event-usage-kind-row"][data-kind="content_favorited"]')).toContainText("1")
  await expect(root.locator('[data-uii="event-usage-surface-row"][data-surface="e2e_search"]')).toContainText("6")
  await expect(root.locator('[data-uii="event-usage-surface-row"][data-surface="e2e_web"]')).toContainText("1")

  // Switching time ranges (24h, 7d) works cleanly.
  const btn24h = root.getByRole("button", { name: "24h", exact: true })
  await btn24h.click()
  await expect(btn24h).toHaveAttribute("aria-pressed", "true")
  await expect(searchKpis.locator('[data-kpi="total_searches"]')).toContainText("4")

  const btn7d = root.getByRole("button", { name: "7d", exact: true })
  await btn7d.click()
  await expect(btn7d).toHaveAttribute("aria-pressed", "true")
  await expect(eventKpis.locator('[data-kpi="total_events"]')).toContainText(
    String(baselineEvents.total_events + 7)
  )

  // Refresh button triggers reload without errors.
  await root.getByRole("button", { name: "Refresh analytics" }).click()
  await expect(searchKpis.locator('[data-kpi="total_searches"]')).toContainText("4")

  expect(pageErrors).toEqual([])
  expect(operatorConsoleErrors).toEqual([])
})

import { randomUUID } from "node:crypto"
import { expect, test, type APIRequestContext } from "@playwright/test"

interface StoredEvent {
  id: string
  event: string
  user_id?: string
  item_id?: string
  request_id?: string
  position?: number
  result_count?: number
  path?: string
  product_key?: string
}

async function listEvents(request: APIRequestContext, user: string): Promise<StoredEvent[]> {
  const res = await request.get(`/__fixture/events?user=${user}`)
  expect(res.status(), await res.text()).toBe(200)
  return (await res.json()) as StoredEvent[]
}

test("unified event tracker records anonymous events and stitches them via useEventTracker on sign-in", async ({
  page,
  request,
}) => {
  const alice = randomUUID()
  await page.goto("/?events")

  const anonId = await page.getByTestId("events-anonymous-id").textContent()
  expect(anonId).toBeTruthy()
  expect(await page.evaluate(() => sessionStorage.getItem("openrails.ui.anonymous_id"))).toBe(anonId)

  // Track both structured content engagement and passive funnel events while signed out.
  const tracked = await page.evaluate(() =>
    window.uii.events.track({
      event: "content_viewed",
      item_id: "gal_e2e_1",
      request_id: "req_e2e_1",
      position: 1,
      result_count: 10,
      surface: "web",
    })
  )
  expect(tracked?.accepted).toBe(1)

  await page.evaluate(() =>
    window.uii.events.trackPageView({
      path: "/pricing",
      productKey: "pro",
      attribution: { source: "google", campaign: "v090" },
    })
  )

  // Signing in triggers useEventTracker -> POST /api/v1/identify automatically.
  await page.evaluate((id) => window.uii.signIn(id), alice)
  await expect(page.getByTestId("session-user")).toHaveText(alice)

  await expect
    .poll(async () => (await listEvents(request, alice)).length, { timeout: 10_000 })
    .toBeGreaterThanOrEqual(2)

  const events = await listEvents(request, alice)
  const contentViewed = events.find((e) => e.event === "content_viewed")
  expect(contentViewed).toMatchObject({
    event: "content_viewed",
    user_id: alice,
    item_id: "gal_e2e_1",
    request_id: "req_e2e_1",
    position: 1,
    result_count: 10,
  })
  const pageViewed = events.find((e) => e.event === "page_viewed")
  expect(pageViewed).toMatchObject({
    event: "page_viewed",
    user_id: alice,
    path: "/pricing",
    product_key: "pro",
  })

  // resetAnonymousId rotates sessionStorage to a fresh anonymous_id.
  const nextAnonId = await page.evaluate(() => window.uii.events.resetAnonymousId())
  expect(nextAnonId).toBeTruthy()
  expect(nextAnonId).not.toBe(anonId)
  expect(await page.evaluate(() => sessionStorage.getItem("openrails.ui.anonymous_id"))).toBe(nextAnonId)
})

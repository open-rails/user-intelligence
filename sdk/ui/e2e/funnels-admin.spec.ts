import { randomUUID } from "node:crypto"
import { expect, test, type APIRequestContext, type Page } from "@playwright/test"

async function signIn(page: Page, user: string) {
  await page.evaluate((id) => window.uii.signIn(id), user)
  await expect(page.getByTestId("session-user")).toHaveText(user)
}

async function seedJourneyEvent(
  request: APIRequestContext,
  payload: {
    event: string
    user_id?: string
    anonymous_id?: string
    signed_in?: boolean
    path?: string
    product_key?: string
    properties?: Record<string, unknown>
  }
) {
  const res = await request.post("/__fixture/journey-event", { data: payload })
  expect(res.status(), await res.text()).toBe(204)
}

test("FunnelsAdmin renders canonical funnel, drop-offs, non-buyers, and custom funnel CRUD + evaluation", async ({
  page,
  request,
}) => {
  const buyer = randomUUID()
  const nonBuyer = randomUUID()
  const tag = randomUUID().slice(0, 8)
  const path = `/subscribe-e2e-${tag}`
  const cta = `upgrade_${tag}`
  const slug = `subscribe-upgrade-${tag}`

  // Seed buyer traversing page_viewed -> cta_clicked -> auth_completed -> checkout_created -> checkout_paid.
  await seedJourneyEvent(request, {
    event: "page_viewed",
    user_id: buyer,
    signed_in: true,
    path,
    product_key: "pro",
  })
  await seedJourneyEvent(request, {
    event: "cta_clicked",
    user_id: buyer,
    signed_in: true,
    path,
    product_key: "pro",
    properties: { cta },
  })
  await seedJourneyEvent(request, { event: "auth_completed", user_id: buyer, signed_in: true })
  await seedJourneyEvent(request, { event: "checkout_created", user_id: buyer, signed_in: true, product_key: "pro" })
  await seedJourneyEvent(request, { event: "checkout_paid", user_id: buyer, signed_in: true, product_key: "pro" })

  // Seed non-buyer dropping off at checkout_created.
  await seedJourneyEvent(request, {
    event: "page_viewed",
    user_id: nonBuyer,
    signed_in: true,
    path,
    product_key: "pro",
  })
  await seedJourneyEvent(request, {
    event: "cta_clicked",
    user_id: nonBuyer,
    signed_in: true,
    path,
    product_key: "pro",
    properties: { cta },
  })
  await seedJourneyEvent(request, {
    event: "checkout_created",
    user_id: nonBuyer,
    signed_in: true,
    product_key: "pro",
  })

  await page.goto("/?funnels-admin")
  const root = page.getByTestId("funnels-admin")

  // Unauthenticated shows sign-in message.
  await expect(root).toContainText("Sign in as an operator to view funnel analytics.")

  // Non-operator gets forbidden.
  await signIn(page, buyer)
  await expect(root).toContainText("Operator permissions are required to view funnel analytics.")

  // Operator loads canonical funnel, drop-offs, and high-intent non-buyers.
  await signIn(page, "operator")
  const canonical = root.locator('[data-uii="funnels-admin-canonical"]')
  await expect(canonical.locator('[data-step="page_viewed"]')).toContainText(/[2-9]\d* actors/)
  await expect(canonical.locator('[data-step="checkout_paid"]')).toContainText(/[1-9]\d* actors/)

  await expect(root.locator('[data-uii="funnels-admin-dropoffs"]')).toContainText("checkout_not_opened")
  await expect(root.locator('[data-uii="funnels-admin-non-buyers"]')).toContainText(nonBuyer.slice(0, 8))

  // Switch to Custom Click-Funnels tab, create an isolated named funnel, and verify exact step counts.
  await root.getByRole("tab", { name: /Custom Click-Funnels/ }).click()
  await root.getByRole("button", { name: "New Funnel" }).click()
  await root.getByLabel("Slug", { exact: true }).fill(slug)
  await root.getByLabel("Name", { exact: true }).fill("Subscribe Upgrade")
  await root.getByLabel("Path (e.g. /subscribe*) 1").fill(path)
  await root.getByLabel("CTA (e.g. subscribe_upgrade) 2").fill(cta)
  await root.getByRole("button", { name: "Save Funnel" }).click()

  const saved = root.locator('[data-uii="funnels-admin-saved"]')
  await expect(saved).toContainText("Subscribe Upgrade")

  const evalCard = root.locator('[data-uii="funnels-admin-evaluation"]')
  await expect(evalCard).toContainText("Subscribe Upgrade")
  await expect(evalCard.locator('tr[data-step-index="0"]')).toContainText("2")
  await expect(evalCard.locator('tr[data-step-index="1"]')).toContainText("2")
  await expect(evalCard.locator('tr[data-step-index="2"]')).toContainText("1")

  // Delete funnel and verify empty state returns.
  await saved.getByRole("button", { name: "Delete" }).click()
  await expect(saved).toContainText("No custom funnels saved yet.")
})

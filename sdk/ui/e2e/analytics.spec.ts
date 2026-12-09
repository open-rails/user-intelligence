import { randomUUID } from "node:crypto"
import { expect, test, type APIRequestContext, type Page } from "@playwright/test"

async function signIn(page: Page, user: string) {
  await page.evaluate((id) => window.uii.signIn(id), user)
  await expect(page.getByTestId("session-user")).toHaveText(user)
}

async function sendFixtureEmail(
  request: APIRequestContext,
  payload: { ID: string; UserID: string; Email: string; Category: string; Title: string; LinkURL?: string; Sensitive?: boolean }
) {
  const res = await request.post("/__fixture/email", { data: payload })
  expect(res.status(), await res.text()).toBe(200)
  return (await res.json()) as { open_url: string; click_url: string }
}

test("EmailAnalyticsDashboard renders KPIs, category funnel, failures, range switching, and auth states", async ({
  page,
  request,
}) => {
  const alice = randomUUID()
  const bob = randomUUID()
  const carol = randomUUID()

  // Seed tracked dunning emails:
  // - alice: opened, clicked, and converted
  // - bob: opened only (no click, no conversion)
  // - carol: bounced (failed)
  const aliceTrack = await sendFixtureEmail(request, {
    ID: `e2e_dun_alice_${alice}`,
    UserID: alice,
    Email: "alice@example.com",
    Category: "openrails.payment_method_failed",
    Title: "Payment failed",
    LinkURL: "https://shop.example/billing",
  })
  expect(aliceTrack.open_url).toContain("/api/inbox/t/o/")
  expect(aliceTrack.click_url).toContain("/api/inbox/t/c/")

  const bobTrack = await sendFixtureEmail(request, {
    ID: `e2e_dun_bob_${bob}`,
    UserID: bob,
    Email: "bob@example.com",
    Category: "openrails.payment_method_failed",
    Title: "Payment failed",
    LinkURL: "https://shop.example/billing",
  })

  await sendFixtureEmail(request, {
    ID: `e2e_dun_carol_${carol}`,
    UserID: carol,
    Email: "bounce@example.invalid",
    Category: "openrails.payment_method_failed",
    Title: "Payment failed",
    LinkURL: "https://shop.example/billing",
  })

  // Sensitive email must return empty tracking URLs.
  const sensitiveTrack = await sendFixtureEmail(request, {
    ID: `e2e_otp_alice_${alice}`,
    UserID: alice,
    Email: "alice@example.com",
    Category: "authkit.login_code",
    Title: "Your login code",
    LinkURL: "https://shop.example/magic",
    Sensitive: true,
  })
  expect(sensitiveTrack.open_url).toBe("")
  expect(sensitiveTrack.click_url).toBe("")

  // Hit real tracking pixel and click redirect routes mounted on inbox.Handler.
  const openRes = await request.get(aliceTrack.open_url)
  expect(openRes.status()).toBe(200)
  expect(openRes.headers()["content-type"]).toBe("image/gif")
  expect(openRes.headers()["cache-control"]).toContain("no-store")

  const clickRes = await request.get(`${aliceTrack.click_url}?url=https://evil.example`, { maxRedirects: 0 })
  expect(clickRes.status()).toBe(302)
  expect(clickRes.headers()["location"]).toBe("https://shop.example/billing")

  const bobOpenRes = await request.get(bobTrack.open_url)
  expect(bobOpenRes.status()).toBe(200)

  // Record alice's recovery conversion in behavior_events.
  const convRes = await request.post("/__fixture/conversion", {
    data: { UserID: alice, ExternalID: `evt_${alice}`, EventType: "subscription_renewed" },
  })
  expect(convRes.status()).toBe(204)

  // Unauthenticated view shows operator sign-in alert.
  await page.goto("/?email-analytics")
  const root = page.getByTestId("email-analytics")
  await expect(root).toContainText("Sign in as an operator to view email analytics.")

  // Non-operator user gets 403 forbidden message.
  await signIn(page, alice)
  await expect(root).toContainText("Operator permissions are required to view email analytics.")

  // Operator loads the full dashboard.
  await signIn(page, "operator")
  await expect(root.locator('[data-kpi="sent"]')).toContainText("3")
  await expect(root.locator('[data-kpi="unique_users"]')).toContainText("2")
  await expect(root.locator('[data-kpi="open_rate"]')).toContainText("100.0%")
  await expect(root.locator('[data-kpi="click_rate"]')).toContainText("50.0%")
  await expect(root.locator('[data-kpi="recovered"]')).toContainText("1")
  await expect(root.locator('[data-kpi="recovered"]')).toContainText("1 after click")
  await expect(root.locator('[data-kpi="failed"]')).toContainText("1")

  // Category breakdown table shows both categories with accurate rows.
  const dunningRow = root.locator('[data-uii="email-analytics-row"][data-category="openrails.payment_method_failed"]')
  await expect(dunningRow).toContainText("openrails.payment_method_failed")
  await expect(dunningRow).toContainText("100.0%")
  await expect(dunningRow).toContainText("50.0%")

  const otpRow = root.locator('[data-uii="email-analytics-row"][data-category="authkit.login_code"]')
  await expect(otpRow).toContainText("authkit.login_code")
  await expect(otpRow).toContainText("—")

  // Recent delivery failures section displays the bounced delivery.
  const failures = root.locator('[data-uii="email-analytics-failures"]')
  await expect(failures).toContainText("openrails.payment_method_failed")
  await expect(failures).toContainText("rejected")

  // Apple Mail Privacy Protection note is visible.
  await expect(root.locator('[data-uii="email-analytics-mpp-note"]')).toContainText("Apple Mail Privacy Protection")

  // Switching time ranges works cleanly.
  const btn7d = root.getByRole("button", { name: "7d", exact: true })
  await btn7d.click()
  await expect(btn7d).toHaveAttribute("aria-pressed", "true")
  await expect(root.locator('[data-kpi="sent"]')).toContainText("3")

  const btnAll = root.getByRole("button", { name: "All", exact: true })
  await btnAll.click()
  await expect(btnAll).toHaveAttribute("aria-pressed", "true")
  await expect(root.locator('[data-kpi="sent"]')).toContainText("3")
})

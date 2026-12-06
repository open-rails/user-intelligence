import { randomUUID } from "node:crypto"
import { expect, test, type APIRequestContext, type Page } from "@playwright/test"

type Fixture = { UserID: string; ID: string; Withdrawn?: boolean; Data?: Record<string, unknown> }

async function publish(request: APIRequestContext, notification: Fixture) {
  const response = await request.post("/__fixture/notification", { data: notification })
  expect(response.status(), await response.text()).toBe(204)
}

async function signIn(page: Page, user: string) {
  await page.evaluate((id) => window.uii.signIn(id), user)
  await expect(page.getByTestId("session-user")).toHaveText(user)
}

async function signOut(page: Page) {
  await page.evaluate(() => window.uii.signOut())
  await expect(page.getByTestId("session-user")).toHaveText("")
}

test("the client's reads, receipts and withdrawals stay with the signed-in user", async ({ page, request }) => {
  const alice = randomUUID()
  const bob = randomUUID()
  const notification = { UserID: alice, ID: "reply:browser" }
  await publish(request, notification)
  await page.goto("/?notifications")
  const refused = await page.evaluate(() => window.uii.client.list().then(() => "", (e: { code: string }) => e.code))
  expect(refused).toBe("unauthenticated")
  await signIn(page, alice)
  await expect(page.getByTestId("notification-count")).toHaveText("1")
  const listed = await page.evaluate(() => window.uii.client.list({ unread: true }, new AbortController().signal))
  expect(listed.items).toHaveLength(1)
  expect(listed.items[0]!.origin).toEqual({ system: "application", scope: "browser", id: "reply:browser" })
  const id = listed.items[0]!.id
  const changed = await page.evaluate(async (id) => {
    const client = window.uii.client
    let updates = 0
    const unsubscribe = client.subscribe(() => updates++)
    const read = await client.setRead(id)
    const unread = await client.list({ unread: true })
    const archived = await client.setDismissed(id)
    const active = await client.list()
    const archive = await client.list({ dismissed: true })
    const reopened = await client.setDismissed(id, false)
    const reset = await client.setRead(id, false)
    const fetched = await client.get(id)
    client.refresh()
    unsubscribe()
    return { read, unread, archived, active, archive, reopened, reset, fetched, updates }
  }, id)
  expect(changed.read.read_at).not.toBeNull()
  expect(changed.unread.items).toHaveLength(0)
  expect(changed.archived.dismissed_at).not.toBeNull()
  expect(changed.active.items).toHaveLength(0)
  expect(changed.archive.items[0]!.id).toBe(id)
  expect(changed.reopened.dismissed_at).toBeNull()
  expect(changed.reset.read_at).toBeNull()
  expect(changed.fetched.id).toBe(id)
  expect(changed.updates).toBe(5)

  await publish(request, { ...notification, Withdrawn: true })
  await page.evaluate(() => window.uii.client.refresh())
  await expect(page.getByTestId("notification-count")).toHaveText("0")
  const gone = await page.evaluate((id) => window.uii.client.get(id).then(() => "", (e: { code: string }) => e.code), id)
  expect(gone).toBe("not_found")
  // A new publication after a withdrawal is a new notice.
  await publish(request, notification)
  expect((await page.evaluate(() => window.uii.client.list())).items).toHaveLength(1)

  await signOut(page)
  await signIn(page, bob)
  await expect(page.getByTestId("notification-count")).toHaveText("0")
  expect((await page.evaluate(() => window.uii.client.list())).items).toHaveLength(0)
})

test("the inbox and bell paginate, share unread state and hide withdrawn notices", async ({ page, request }) => {
  const alice = randomUUID()
  const bob = randomUUID()
  const notices = ["widget:first", "widget:second", "widget:third"]
  const send = (ID: string, Withdrawn = false) => publish(request, { UserID: alice, ID, Withdrawn })
  for (const id of notices) await send(id)
  await page.goto("/?notification-widgets")
  const inbox = page.getByTestId("notification-inbox")
  await expect(inbox).toContainText("Sign in to see your notifications.")
  await expect(inbox.getByRole("button", { name: "Sign in", exact: true })).toBeVisible()
  await expect(page.locator('[data-uii="notification-bell"]')).toHaveCount(0)
  await signIn(page, alice)
  const rows = inbox.locator('[data-uii="notification-item"]')
  const more = inbox.getByRole("button", { name: "Show more", exact: true })
  await expect(rows).toHaveCount(1)
  await more.click()
  await expect(rows).toHaveCount(2)
  await more.click()
  await expect(rows).toHaveCount(3)
  await expect(more).toHaveCount(0)

  const bell = page.getByRole("button", { name: "Notifications, unread items", exact: true })
  await bell.click()
  const popup = page.getByRole("dialog", { name: "Notifications", exact: true })
  await expect(popup.locator('[data-uii="notification-item"]')).toHaveCount(3)
  await page.keyboard.press("Escape")
  await expect(popup).toHaveCount(0)
  await expect(bell).toBeFocused()

  for (const id of notices) {
    const row = rows.filter({ hasText: id })
    await row.getByRole("button", { name: "Mark read", exact: true }).click()
    await expect(row).toHaveAttribute("data-unread", "false")
  }
  await expect(bell).toHaveCount(0)
  await expect(page.locator('[data-uii="notification-unread"]')).toHaveCount(0)
  const first = rows.filter({ hasText: notices[0]! })
  await first.getByRole("button", { name: "Dismiss", exact: true }).click()
  await expect(rows).toHaveCount(2)

  await page.reload()
  await inbox.getByRole("button", { name: "Archived", exact: true }).click()
  await expect(rows).toHaveCount(1)
  await expect(rows).toHaveAttribute("data-unread", "false")
  await rows.getByRole("button", { name: "Restore to inbox", exact: true }).click()
  await expect(inbox.getByRole("status")).toHaveText("No notifications yet.")
  await inbox.getByRole("button", { name: "All", exact: true }).click()
  await expect(rows).toHaveCount(1)
  await more.click()
  await expect(rows).toHaveCount(2)
  await more.click()
  await expect(rows).toHaveCount(3)
  await first.getByRole("button", { name: "Mark unread", exact: true }).click()
  await expect(bell).toBeVisible()

  await send(notices[0]!, true)
  await inbox.getByRole("button", { name: "Refresh notifications", exact: true }).click()
  await expect(rows).toHaveCount(2)
  await expect(first).toHaveCount(0)
  await expect(bell).toHaveCount(0)
  await send(notices[0]!)
  await inbox.getByRole("button", { name: "Refresh notifications", exact: true }).click()
  await expect(rows).toHaveCount(3)
  await expect(first).toHaveAttribute("data-unread", "true")
  await expect(bell).toBeVisible()

  await signOut(page)
  await expect(rows).toHaveCount(0)
  await expect(page.locator('[data-uii="notification-bell"]')).toHaveCount(0)
  await signIn(page, bob)
  await expect(inbox.getByRole("status").filter({ hasText: /^No notifications yet\.$/ })).toBeVisible()
  await expect(rows).toHaveCount(0)
  await expect(page.locator('[data-uii="notification-unread"]')).toHaveCount(0)

  await signOut(page)
  await page.goto("/?notification-widgets&notification-default")
  await signIn(page, alice)
  await expect(inbox.getByText("You have a new notification", { exact: true })).toHaveCount(1)
})

test("views read on open, return and change, never on a timer, each only its own", async ({ page, request }) => {
  const alice = randomUUID()
  for (const id of ["reads:first", "reads:second", "reads:third"]) await publish(request, { UserID: alice, ID: id })
  await page.clock.install()
  await page.goto("/?notification-widgets&unread-probe")
  // Each signed-in read, named by its view: the unread indicators ask for one
  // unread item; the page's inbox pages by one, the bell's by twenty.
  const reads: string[] = []
  page.on("request", async (r) => {
    const url = new URL(r.url())
    if (r.method() !== "GET" || url.pathname !== "/api/inbox/me/notifications" || !(await r.allHeaders())["authorization"]) return
    reads.push(
      url.searchParams.get("unread") === "true"
        ? "unread"
        : `inbox:${url.searchParams.get("limit")}${url.searchParams.has("cursor") ? ":next" : ""}`
    )
  })
  const settled = async (expected: string[]) => {
    await expect.poll(() => [...reads].sort()).toEqual([...expected].sort())
    await page.waitForTimeout(500)
    expect([...reads].sort()).toEqual([...expected].sort())
    reads.length = 0
  }
  await signIn(page, alice)
  const inbox = page.getByTestId("notification-inbox")
  const rows = inbox.locator('[data-uii="notification-item"]')
  await expect(rows).toHaveCount(1)
  await expect(page.getByTestId("unread-probe")).toHaveText("true")
  await settled(["unread", "unread", "inbox:1"])
  // Another page reads that page alone.
  const more = inbox.getByRole("button", { name: "Show more", exact: true })
  await more.click()
  await expect(rows).toHaveCount(2)
  await more.click()
  await expect(rows).toHaveCount(3)
  await settled(["inbox:1:next", "inbox:1:next"])
  // Idle: nothing reads, however long.
  await page.clock.runFor("10:00")
  await page.clock.setSystemTime(Date.now())
  await settled([])
  // Back on the page: the unread indicators read; the inbox stays as it was.
  await page.evaluate(() => {
    document.dispatchEvent(new Event("visibilitychange"))
    window.dispatchEvent(new Event("focus"))
  })
  await settled(["unread", "unread"])
  // Opening the bell reads its dot and its own inbox, nothing else.
  const bell = page.getByRole("button", { name: "Notifications, unread items", exact: true })
  await bell.click()
  const popup = page.getByRole("dialog", { name: "Notifications", exact: true })
  await expect(popup.locator('[data-uii="notification-item"]')).toHaveCount(3)
  await settled(["unread", "inbox:20"])
  await page.keyboard.press("Escape")
  await expect(popup).toHaveCount(0)
  // A change reads every view again, the three shown items in one read.
  await rows.filter({ hasText: "reads:first" }).getByRole("button", { name: "Mark read", exact: true }).click()
  await settled(["unread", "unread", "inbox:3"])
  await expect(rows).toHaveCount(3)
})

test("default renderer displays data.body, falls back to data.message, and allows only http(s) links", async ({ page, request }) => {
  const user = randomUUID()
  const items: Array<{ id: string; data: Record<string, unknown> }> = [
    {
      id: "default:body-and-https",
      data: {
        title: "Your payment failed",
        body: "We could not charge your card.",
        link: { label: "Update your card", url: "https://shop.example/billing" },
      },
    },
    {
      id: "default:message-fallback",
      data: { title: "Legacy notice", message: "Legacy message fallback." },
    },
    {
      id: "default:body-wins",
      data: { title: "Body wins", body: "Preferred body text.", message: "Ignored legacy text." },
    },
    {
      id: "default:http-string-link",
      data: { title: "Plain http link", link: "http://shop.example/help" },
    },
    {
      id: "default:unsafe-javascript",
      data: { title: "Unsafe JS Lower", body: "Still readable.", link: { label: "Exploit", url: "javascript:alert(1)" } },
    },
    {
      id: "default:unsafe-javascript-upper",
      data: { title: "Unsafe JS Upper", body: "No link here.", link: { label: "Exploit 2", url: "  JAVASCRIPT:alert(1)" } },
    },
    {
      id: "default:unsafe-data",
      data: { title: "Unsafe Data", body: "No data URI.", link: { label: "Data URI", url: "data:text/html,<script>alert(1)</script>" } },
    },
    {
      id: "default:unsafe-vbscript",
      data: { title: "Unsafe VBScript", body: "No vbscript.", link: "vbscript:msgbox(1)" },
    },
    {
      id: "default:unsafe-relative",
      data: { title: "Relative Link", body: "Not absolute.", link: { label: "Relative", url: "/admin" } },
    },
  ]
  for (const item of items) {
    await publish(request, { UserID: user, ID: item.id, Data: item.data })
  }

  await page.goto("/?notification-widgets&notification-default&page-size=20")
  await signIn(page, user)
  const inbox = page.getByTestId("notification-inbox")
  const rows = inbox.locator('[data-uii="notification-item"]')
  await expect(rows).toHaveCount(items.length)

  // OpenRails/outbox data.body + safe https link render properly.
  const bodyRow = rows.filter({ hasText: "Your payment failed" })
  await expect(bodyRow).toContainText("We could not charge your card.")
  const billingLink = bodyRow.getByRole("link", { name: "Update your card", exact: true })
  await expect(billingLink).toHaveAttribute("href", "https://shop.example/billing")
  await expect(billingLink).toHaveAttribute("rel", "noopener noreferrer")

  // Legacy data.message fallback renders when data.body is absent.
  const legacyRow = rows.filter({ hasText: "Legacy notice" })
  await expect(legacyRow).toContainText("Legacy message fallback.")

  // data.body takes precedence over data.message when both are present.
  const bothRow = rows.filter({ hasText: "Body wins" })
  await expect(bothRow).toContainText("Preferred body text.")
  await expect(bothRow).not.toContainText("Ignored legacy text.")

  // Safe http string link renders with href as label.
  const httpRow = rows.filter({ hasText: "Plain http link" })
  await expect(httpRow.getByRole("link", { name: "http://shop.example/help", exact: true })).toHaveAttribute(
    "href",
    "http://shop.example/help"
  )

  // Unsafe schemes and relative URLs NEVER render an anchor element.
  for (const title of ["Unsafe JS Lower", "Unsafe JS Upper", "Unsafe Data", "Unsafe VBScript", "Relative Link"]) {
    const unsafeRow = rows.filter({ hasText: title })
    await expect(unsafeRow).toBeVisible()
    await expect(unsafeRow.locator("a")).toHaveCount(0)
  }
})

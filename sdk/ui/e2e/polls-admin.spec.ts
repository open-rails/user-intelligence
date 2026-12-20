import { randomUUID } from "node:crypto"
import { expect, test, type Page } from "@playwright/test"

async function signIn(page: Page, user: string) {
  await page.evaluate((id) => window.uii.signIn(id), user)
  await expect(page.getByTestId("session-user")).toHaveText(user)
}

test("PollsAdmin handles auth states, preview, draft creation, language filter, pagination, and close errors", async ({
  page,
}) => {
  await page.goto("/?polls-admin&page-size=2")
  const root = page.getByTestId("polls-admin")

  // Unauthenticated view shows operator sign-in alert.
  await expect(root).toContainText("Sign in as an operator to manage polls.")

  // Non-operator user gets 403 forbidden alert.
  await signIn(page, randomUUID())
  await expect(root).toContainText("Operator permissions are required to manage polls.")

  // Operator loads empty list.
  await signIn(page, "operator")
  await expect(root).toContainText("No polls created yet.")

  // Preview mode shows live draft preview.
  await root.getByLabel("Question").fill("Preferred reader mode?")
  await root.getByPlaceholder("Option 1").fill("Vertical scroll")
  await root.getByPlaceholder("Option 2").fill("Page flip")
  await root.getByLabel("Save as draft").check()
  await root.getByRole("button", { name: "Preview" }).click()
  const preview = root.locator('[data-uii="polls-admin-preview"]')
  await expect(preview).toContainText("Preferred reader mode?")
  await expect(preview).toContainText("Draft")
  await expect(preview).toContainText("Vertical scroll")
  await expect(preview).toContainText("Page flip")

  // Submit draft poll — draft renders "Edit" and "Publish" instead of "Close poll".
  await root.getByRole("button", { name: "Create poll" }).click()
  await expect(root.locator('[data-uii="polls-admin-item"]')).toHaveCount(1)
  const draftItem = root.locator('[data-uii="polls-admin-item"]').first()
  await expect(draftItem).toHaveAttribute("data-status", "draft")
  await expect(draftItem.getByRole("button", { name: "Publish" })).toBeVisible()
  await expect(draftItem.getByRole("button", { name: "Close poll" })).toHaveCount(0)

  // Edit draft poll (question + add an option) before publishing.
  await draftItem.getByRole("button", { name: "Edit" }).click()
  const editForm = draftItem.locator('[data-uii="polls-admin-edit-form"]')
  await expect(editForm).toBeVisible()
  await editForm.getByLabel("Question").fill("Preferred reader mode (edited)?")
  await editForm.getByRole("button", { name: "Add option" }).click()
  await editForm.getByPlaceholder("Option 3").fill("Webtoon strip")
  await editForm.getByRole("button", { name: "Save changes" }).click()
  await expect(editForm).toHaveCount(0)
  await expect(draftItem).toContainText("Preferred reader mode (edited)?")
  await expect(draftItem).toContainText("Webtoon strip")

  // Publish draft poll -> transitions to active and reveals "Close poll".
  await draftItem.getByRole("button", { name: "Publish" }).click()
  await expect(draftItem).toHaveAttribute("data-status", "active")
  await expect(draftItem.getByRole("button", { name: "Close poll" })).toBeVisible()

  // Create two active polls (one English, one Japanese) so cursor pagination triggers with pageSize=2.
  await root.getByLabel("Question", { exact: true }).fill("Favorite genre?")
  await root.getByLabel("Language", { exact: true }).selectOption("en")
  await root.getByPlaceholder("Option 1").fill("Sci-fi")
  await root.getByPlaceholder("Option 2").fill("Fantasy")
  await root.getByRole("button", { name: "Create poll" }).click()
  await expect(root.locator('[data-uii="polls-admin-item"]')).toHaveCount(2)

  await root.getByLabel("Question", { exact: true }).fill("次の特集テーマは？")
  await root.getByLabel("Language", { exact: true }).selectOption("ja")
  await root.getByPlaceholder("Option 1").fill("イラスト")
  await root.getByPlaceholder("Option 2").fill("漫画")
  await root.getByRole("button", { name: "Create poll" }).click()

  // Cursor pagination: page 1 has 2 items, Next page shows page 2 with 1 item.
  const pagination = root.locator('[data-uii="polls-admin-pagination"]')
  await expect(pagination).toContainText("Page 1 · 2 shown")
  await pagination.getByRole("button", { name: "Next page" }).click()
  await expect(pagination).toContainText("Page 2 · 1 shown")
  await pagination.getByRole("button", { name: "First page" }).click()
  await expect(pagination).toContainText("Page 1 · 2 shown")

  // Multi-language filtering narrows to Japanese poll.
  await root.getByLabel("Filter by language").selectOption("ja")
  await expect(root.locator('[data-uii="polls-admin-item"]')).toHaveCount(1)
  await expect(root.locator('[data-uii="polls-admin-item"]').first()).toContainText("次の特集テーマは？")

  // Clicking "Close poll" requires explicit confirmation (Cancel dismisses without closing).
  await root.getByRole("button", { name: "Close poll" }).first().click()
  await expect(root.locator('[data-uii="polls-admin-close-confirm"]')).toBeVisible()
  await root.getByRole("button", { name: "Cancel" }).click()
  await expect(root.locator('[data-uii="polls-admin-close-confirm"]')).toHaveCount(0)

  // Inline error display when confirmed close fails.
  await page.route("**/api/admin/user-polls/questions/*/close", (route) =>
    route.fulfill({
      status: 500,
      contentType: "application/json",
      body: JSON.stringify({ error: { code: "internal_error", message: "simulated close failure" } }),
    })
  )
  await root.getByRole("button", { name: "Close poll" }).first().click()
  await root.getByRole("button", { name: "Confirm close" }).click()
  await expect(root.locator('[data-uii="polls-admin-close-error"]')).toContainText("simulated close failure")

  // Unroute and close cleanly via confirmation.
  await page.unroute("**/api/admin/user-polls/questions/*/close")
  await root.getByRole("button", { name: "Close poll" }).first().click()
  await root.getByRole("button", { name: "Confirm close" }).click()
  const closedItem = root.locator('[data-uii="polls-admin-item"]').first()
  await expect(closedItem).toHaveAttribute("data-status", "closed")
  await expect(root.locator('[data-uii="polls-admin-close-error"]')).toHaveCount(0)

  // Reopen closed poll -> transitions back to active.
  await expect(closedItem.getByRole("button", { name: "Reopen" })).toBeVisible()
  await closedItem.getByRole("button", { name: "Reopen" }).click()
  await expect(closedItem).toHaveAttribute("data-status", "active")
  await expect(closedItem.getByRole("button", { name: "Close poll" })).toBeVisible()
})

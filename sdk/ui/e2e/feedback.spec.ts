import { randomUUID } from "node:crypto"
import { expect, test, type APIRequestContext } from "@playwright/test"

const subject = { system: "openrails", type: "subscription", id: "sub_browser" }

type Stored = { id: string; customer_id: string; prompt: string; subject: typeof subject | null; text: string; producer: string; erased_at: string | null }

async function stored(request: APIRequestContext, user: string): Promise<Stored[]> {
  const response = await request.get(`/__fixture/feedback?user=${user}`)
  expect(response.status(), await response.text()).toBe(200)
  return response.json()
}

test("the feedback box records each answer as the signed-in user's", async ({ page, request }) => {
  const alice = randomUUID()
  await page.goto("/?feedback")
  const box = page.getByTestId("feedback")
  const field = box.getByRole("textbox", { name: "Why are you canceling?", exact: true })
  const send = box.getByRole("button", { name: "Send", exact: true })

  // Signed out, the server refuses; the box says why and keeps the words.
  await expect(send).toBeDisabled()
  await field.fill("Too expensive.")
  await send.click()
  await expect(box.getByRole("alert")).toHaveText("Sign in to send feedback.")
  await expect(field).toHaveValue("Too expensive.")
  await expect(field).toHaveAccessibleDescription("Sign in to send feedback.")

  await page.evaluate((id) => window.uii.signIn(id), alice)
  await expect(page.getByTestId("session-user")).toHaveText(alice)
  await expect(field).toHaveValue("")
  await field.fill(" \n ")
  await expect(send).toBeDisabled()
  await field.fill("Too expensive for how often I read.")
  await send.click()
  const thanks = box.getByRole("status")
  await expect(thanks).toHaveText("Thanks for your feedback.")
  await expect(thanks).toBeFocused()
  await expect(field).toHaveCount(0)
  await expect(page.getByTestId("feedback-submitted")).not.toHaveText("")
  const id = await page.getByTestId("feedback-submitted").textContent()

  // A second answer about the same subject is kept beside the first.
  const second = await page.evaluate(
    (subject) => window.uii.client.submitFeedback({ prompt: "cancellation", subject, text: "And the reader is slow." }),
    subject
  )
  expect(second).toMatchObject({ prompt: "cancellation", subject, text: "And the reader is slow." })
  const answers = await stored(request, alice)
  expect(answers.map((a) => a.text)).toEqual(["And the reader is slow.", "Too expensive for how often I read."])
  expect(answers[1]).toMatchObject({ id, customer_id: alice, prompt: "cancellation", subject, producer: "customer", erased_at: null })

  const refused = await page.evaluate(() =>
    window.uii.client.submitFeedback({ prompt: "Cancel Reason", text: "x" }).then(
      () => "",
      (e: { code: string }) => e.code
    )
  )
  expect(refused).toBe("invalid_request")
  expect(await stored(request, alice)).toHaveLength(2)
})

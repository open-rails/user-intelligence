import assert from "node:assert/strict"
import test from "node:test"
import { createInboxClient, InboxError } from "@openrails/user-intelligence-ui/client"

test("createInboxClient wraps non-JSON 2xx responses and header provider errors as InboxError", async () => {
  const htmlClient = createInboxClient({
    baseUrl: "/api/inbox",
    fetch: async () => new Response("<html>not json</html>", { status: 200, headers: { "Content-Type": "text/html" } }),
  })
  await assert.rejects(
    () => htmlClient.list(),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 200)
      assert.equal(err.code, "invalid_response")
      return true
    }
  )

  const badHeadersClient = createInboxClient({
    baseUrl: "/api/inbox",
    headers: async () => {
      throw new Error("headers unavailable")
    },
    fetch: async () => Response.json({ items: [], next_cursor: "" }),
  })
  await assert.rejects(
    () => badHeadersClient.list(),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 0)
      assert.equal(err.message, "headers unavailable")
      return true
    }
  )
})

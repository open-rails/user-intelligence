import assert from "node:assert/strict"
import test from "node:test"
import { InboxError } from "@openrails/user-intelligence-ui/client"
import {
  createPollsAdminClient,
  createPollsClient,
  type PollQuestion,
  type PollQuestionPage,
} from "@openrails/user-intelligence-ui/polls"

interface RecordedCall {
  url: string
  method: string | undefined
  headers: Headers
  body: Record<string, unknown> | undefined
}

const sampleQuestion: PollQuestion = {
  id: "0193a6f2-0000-7000-8000-000000000010",
  scope: "site-main",
  question: "Which topics next?",
  language: "en",
  max_choices: 3,
  allow_vote_change: true,
  is_active: true,
  live_at: "2026-12-06T00:00:00Z",
  closes_at: null,
  subject: { system: "contentkit", type: "post", id: "post_42" },
  options: [
    {
      id: "0193a6f2-0000-7000-8000-000000000011",
      question_id: "0193a6f2-0000-7000-8000-000000000010",
      label: "Go",
      position: 0,
      vote_count: 2,
      voter_share: 1,
    },
    {
      id: "0193a6f2-0000-7000-8000-000000000012",
      question_id: "0193a6f2-0000-7000-8000-000000000010",
      label: "Postgres",
      position: 1,
      vote_count: 1,
      voter_share: 0.5,
    },
  ],
  total_voters: 2,
  total_votes: 3,
  viewer_choices: ["0193a6f2-0000-7000-8000-000000000011"],
  created_at: "2026-12-06T00:00:00Z",
  updated_at: "2026-12-06T00:00:00Z",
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

test("createPollsClient lists questions with filters, loads one question, and submits multi-select votes", async () => {
  let token: string | null = null
  const { calls, fetch: mockFetch } = makeMockFetch((call) => {
    if (call.method === "GET" && call.url.includes("/questions?")) {
      return Response.json({ items: [sampleQuestion], next_cursor: "", has_more: false }, { status: 200 })
    }
    return Response.json(sampleQuestion, { status: 200 })
  })

  const client = createPollsClient({
    baseUrl: "/api/polls/",
    getAccessToken: () => token,
    getAnonymousId: () => "anon-1",
    fetch: mockFetch,
  })

  const listed = await client.listQuestions({
    language: "en",
    subject: { system: "contentkit", type: "post", id: "post_42" },
  })
  assert.equal(listed.length, 1)
  assert.equal(listed[0]?.id, sampleQuestion.id)
  assert.equal(
    calls[0]?.url,
    "/api/polls/questions?language=en&subject_system=contentkit&subject_type=post&subject_id=post_42"
  )
  assert.equal(calls[0]?.headers.get("Authorization"), null)
  assert.equal(calls[0]?.headers.get("X-Anonymous-Id"), "anon-1")

  // Anonymous getQuestion sends X-Anonymous-Id header and never puts anonymous_id in the URL.
  const anonLoaded = await client.getQuestion(sampleQuestion.id)
  assert.equal(anonLoaded.total_voters, 2)
  assert.equal(calls[1]?.url, `/api/polls/questions/${sampleQuestion.id}`)
  assert.equal(calls[1]?.headers.get("X-Anonymous-Id"), "anon-1")

  // Anonymous vote sends anonymous_id in the JSON body.
  await client.vote(sampleQuestion.id, ["0193a6f2-0000-7000-8000-000000000011"])
  assert.deepEqual(calls[2]?.body, {
    option_ids: ["0193a6f2-0000-7000-8000-000000000011"],
    anonymous_id: "anon-1",
  })

  // Signed-in requests omit X-Anonymous-Id header and omit anonymous_id from URL and vote body.
  token = "jwt-123"
  const loaded = await client.getQuestion(sampleQuestion.id)
  assert.equal(loaded.total_voters, 2)
  assert.equal(calls[3]?.url, `/api/polls/questions/${sampleQuestion.id}`)
  assert.equal(calls[3]?.headers.get("Authorization"), "Bearer jwt-123")
  assert.equal(calls[3]?.headers.get("X-Anonymous-Id"), null)

  const votedMulti = await client.vote(sampleQuestion.id, [
    "0193a6f2-0000-7000-8000-000000000011",
    "0193a6f2-0000-7000-8000-000000000012",
  ])
  assert.equal(votedMulti.id, sampleQuestion.id)
  assert.equal(calls[4]?.method, "POST")
  assert.equal(calls[4]?.url, `/api/polls/questions/${sampleQuestion.id}/vote`)
  assert.equal(calls[4]?.headers.get("Content-Type"), "application/json")
  assert.equal(calls[4]?.headers.get("X-Anonymous-Id"), null)
  assert.deepEqual(calls[4]?.body, {
    option_ids: ["0193a6f2-0000-7000-8000-000000000011", "0193a6f2-0000-7000-8000-000000000012"],
  })

  // Single string optionId is normalized to option_ids: [id].
  await client.vote(sampleQuestion.id, "0193a6f2-0000-7000-8000-000000000011")
  assert.deepEqual(calls[5]?.body, {
    option_ids: ["0193a6f2-0000-7000-8000-000000000011"],
  })
})

test("createPollsClient wraps non-JSON 2xx responses and token/header provider errors as InboxError", async () => {
  const htmlClient = createPollsClient({
    baseUrl: "/api/polls",
    fetch: async () => new Response("<html>proxy error</html>", { status: 200, headers: { "Content-Type": "text/html" } }),
  })
  await assert.rejects(
    () => htmlClient.getQuestion(sampleQuestion.id),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 200)
      assert.equal(err.code, "invalid_response")
      return true
    }
  )

  const tokenFailClient = createPollsClient({
    baseUrl: "/api/polls",
    getAccessToken: async () => {
      throw new Error("token refresh failed")
    },
    fetch: async () => Response.json(sampleQuestion),
  })
  await assert.rejects(
    () => tokenFailClient.getQuestion(sampleQuestion.id),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 0)
      assert.equal(err.message, "token refresh failed")
      return true
    }
  )
})

test("createPollsClient surfaces structured poll errors and network errors as InboxError", async () => {
  const { fetch: conflictFetch } = makeMockFetch(() =>
    Response.json({ error: { code: "already_voted", message: "viewer has already voted" } }, { status: 409 })
  )
  const conflictClient = createPollsClient({ baseUrl: "/api/polls", fetch: conflictFetch })

  await assert.rejects(
    () => conflictClient.vote(sampleQuestion.id, ["0193a6f2-0000-7000-8000-000000000011"]),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 409)
      assert.equal(err.code, "already_voted")
      return true
    }
  )

  const failingFetch: typeof fetch = async () => {
    throw new TypeError("Failed to fetch")
  }
  const offlineClient = createPollsClient({ baseUrl: "/api/polls", fetch: failingFetch })
  await assert.rejects(
    () => offlineClient.getQuestion(sampleQuestion.id),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 0)
      assert.equal(err.code, "network_error")
      return true
    }
  )
})

test("createPollsAdminClient lists cursor pages, loads, creates drafts, edits, publishes, closes, reopens, and supports refresh", async () => {
  const samplePage: PollQuestionPage = {
    items: [sampleQuestion],
    next_cursor: "cur_page_2",
    has_more: true,
  }
  const { calls, fetch: mockFetch } = makeMockFetch((call) => {
    if (call.method === "GET" && call.url.includes("/questions?")) {
      return Response.json(samplePage, { status: 200 })
    }
    if (call.method === "POST" && call.url.endsWith("/questions")) {
      return Response.json({ ...sampleQuestion, is_active: false }, { status: 201 })
    }
    if (call.method === "PATCH") {
      return Response.json({ ...sampleQuestion, question: "Updated question?" }, { status: 200 })
    }
    if (call.method === "POST" && call.url.endsWith("/publish")) {
      return Response.json({ ...sampleQuestion, is_active: true, closes_at: null }, { status: 200 })
    }
    if (call.method === "POST" && call.url.endsWith("/close")) {
      return Response.json({ ...sampleQuestion, is_active: false, closes_at: "2026-12-11T00:00:00Z" }, { status: 200 })
    }
    if (call.method === "POST" && call.url.endsWith("/reopen")) {
      return Response.json({ ...sampleQuestion, is_active: true, closes_at: null }, { status: 200 })
    }
    return Response.json(sampleQuestion, { status: 200 })
  })

  const client = createPollsAdminClient({
    baseUrl: "/api/admin/user-polls/",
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

  const page = await client.listQuestions({
    language: "en",
    includeClosed: false,
    includeInactive: false,
    month: "2026-12",
    limit: 25,
    cursor: "cur_page_1",
  })
  assert.equal(page.items.length, 1)
  assert.equal(page.has_more, true)
  assert.equal(page.next_cursor, "cur_page_2")
  assert.equal(
    calls[0]?.url,
    "/api/admin/user-polls/questions?include_closed=false&include_inactive=false&language=en&month=2026-12&limit=25&cursor=cur_page_1"
  )
  assert.equal(calls[0]?.headers.get("Authorization"), "Bearer staff-jwt")

  const loaded = await client.getQuestion(sampleQuestion.id)
  assert.equal(loaded.id, sampleQuestion.id)
  assert.equal(calls[1]?.url, `/api/admin/user-polls/questions/${sampleQuestion.id}`)

  const created = await client.createQuestion({
    question: "Draft poll?",
    language: "en",
    max_choices: 2,
    allow_vote_change: true,
    is_active: false,
    options: [{ label: "A" }, { label: "B" }],
  })
  assert.equal(created.is_active, false)
  assert.equal(calls[2]?.method, "POST")
  assert.equal(calls[2]?.headers.get("Content-Type"), "application/json")
  assert.deepEqual(calls[2]?.body, {
    question: "Draft poll?",
    language: "en",
    max_choices: 2,
    allow_vote_change: true,
    is_active: false,
    options: [{ label: "A" }, { label: "B" }],
  })

  const published = await client.publishQuestion(sampleQuestion.id)
  assert.equal(published.is_active, true)
  assert.equal(published.closes_at, null)
  assert.equal(calls[3]?.method, "POST")
  assert.equal(calls[3]?.url, `/api/admin/user-polls/questions/${sampleQuestion.id}/publish`)

  const closed = await client.closeQuestion(sampleQuestion.id)
  assert.equal(closed.is_active, false)
  assert.equal(closed.closes_at, "2026-12-11T00:00:00Z")
  assert.equal(calls[4]?.method, "POST")
  assert.equal(calls[4]?.url, `/api/admin/user-polls/questions/${sampleQuestion.id}/close`)

  const updated = await client.updateQuestion(sampleQuestion.id, {
    question: "Updated question?",
    closes_at: null,
  })
  assert.equal(updated.question, "Updated question?")
  assert.equal(calls[5]?.method, "PATCH")
  assert.equal(calls[5]?.url, `/api/admin/user-polls/questions/${sampleQuestion.id}`)
  assert.equal(calls[5]?.headers.get("Content-Type"), "application/json")
  assert.deepEqual(calls[5]?.body, {
    question: "Updated question?",
    closes_at: null,
  })

  const reopened = await client.reopenQuestion(sampleQuestion.id)
  assert.equal(reopened.is_active, true)
  assert.equal(reopened.closes_at, null)
  assert.equal(calls[6]?.method, "POST")
  assert.equal(calls[6]?.url, `/api/admin/user-polls/questions/${sampleQuestion.id}/reopen`)
})

test("createPollsAdminClient maps HTTP and network failures to InboxError", async () => {
  const forbiddenClient = createPollsAdminClient({
    baseUrl: "/api/admin/user-polls",
    fetch: async () => Response.json({ error: { code: "forbidden", message: "operator access required" } }, { status: 403 }),
  })
  await assert.rejects(
    () => forbiddenClient.closeQuestion(sampleQuestion.id),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 403)
      assert.equal(err.code, "forbidden")
      assert.equal(err.message, "operator access required")
      return true
    }
  )

  const notDraftClient = createPollsAdminClient({
    baseUrl: "/api/admin/user-polls",
    fetch: async () => Response.json({ error: { code: "not_draft", message: "polls: question is not a draft" } }, { status: 409 }),
  })
  await assert.rejects(
    () => notDraftClient.publishQuestion(sampleQuestion.id),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 409)
      assert.equal(err.code, "not_draft")
      return true
    }
  )

  const notClosedClient = createPollsAdminClient({
    baseUrl: "/api/admin/user-polls",
    fetch: async () => Response.json({ error: { code: "not_closed", message: "polls: question is not closed" } }, { status: 409 }),
  })
  await assert.rejects(
    () => notClosedClient.reopenQuestion(sampleQuestion.id),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 409)
      assert.equal(err.code, "not_closed")
      return true
    }
  )

  const offlineClient = createPollsAdminClient({
    baseUrl: "/api/admin/user-polls",
    fetch: async () => {
      throw new TypeError("Failed to fetch")
    },
  })
  await assert.rejects(
    () => offlineClient.listQuestions(),
    (err: unknown) => {
      assert.ok(err instanceof InboxError)
      assert.equal(err.status, 0)
      assert.equal(err.code, "network_error")
      return true
    }
  )
})

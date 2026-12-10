import { randomUUID } from "node:crypto"
import { expect, test } from "@playwright/test"

interface DemoCard {
  badge: string
}

test("discovery client enforces non-bypassable forced_filters, exclude_hidden, and retries once on expired token", async ({
  page,
  request,
}) => {
  const alice = randomUUID()
  const prefix = `disc_${randomUUID().slice(0, 8)}`

  // 1. Seed 3 catalog items: safe, safe+hidden, and r18 (mature).
  const seedRes = await request.post("/__fixture/catalog", {
    data: {
      items: [
        {
          system: "contentkit",
          type: "gallery",
          id: `${prefix}_safe`,
          title: `Starlight ${prefix} Safe`,
          tags: ["sci-fi"],
          facets: { rating: ["all_ages"], run: [prefix] },
          card: { badge: "safe" },
          active: true,
        },
        {
          system: "contentkit",
          type: "gallery",
          id: `${prefix}_hidden`,
          title: `Starlight ${prefix} Hidden`,
          tags: ["sci-fi"],
          facets: { rating: ["all_ages"], run: [prefix] },
          card: { badge: "hidden" },
          active: true,
        },
        {
          system: "contentkit",
          type: "gallery",
          id: `${prefix}_r18`,
          title: `Starlight ${prefix} Mature`,
          tags: ["sci-fi"],
          facets: { rating: ["r18"], run: [prefix] },
          card: { badge: "r18" },
          active: true,
        },
      ],
    },
  })
  expect(seedRes.status(), await seedRes.text()).toBe(204)

  // 2. Record content_hidden for Alice on the hidden item.
  const hideRes = await request.post("/api/v1/events", {
    headers: { Authorization: `Bearer ${alice}` },
    data: {
      event: "content_hidden",
      subject: { system: "contentkit", type: "gallery", id: `${prefix}_hidden` },
      value: 1,
    },
  })
  expect(hideRes.status(), await hideRes.text()).toBe(202)

  // 3. Exercise createDiscoveryClient directly in Chromium against mounted DiscoveryHandler!
  await page.goto("/")

  const outcome = await page.evaluate(
    async ({ userId, runPrefix }) => {
      let tokenCalls = 0
      const client = window.uii.createDiscoveryClient({
        baseUrl: "/api/v1/intelligence",
        pathPrefix: "",
        expectedScope: "site",
        getToken: async () => {
          tokenCalls += 1
          const res = await fetch("/__fixture/query-token", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
              user_id: userId,
              // First call returns an expired token to verify transparent 401 retry!
              expired: tokenCalls === 1,
              forced_filters: {
                and: [
                  { facet_eq: { key: "rating", value: "all_ages" } },
                  { facet_eq: { key: "run", value: runPrefix } },
                ],
              },
            }),
          })
          const data = (await res.json()) as { token: string }
          return data.token
        },
      })

      // Attempt to OR rating=r18 in caller filter — forced_filters MUST still block r18!
      const searchRes = await client.search<DemoCard>({
        query: "Starlight",
        exclude_hidden: true,
        filter: {
          or: [
            { facet_eq: { key: "rating", value: "r18" } },
            { facet_eq: { key: "rating", value: "all_ages" } },
          ],
        },
      })

      const recRes = await client.recommend<DemoCard>({ exclude_hidden: true })
      const rankRes = await client.rankings<DemoCard>({ exclude_hidden: true })

      // Empty-query browse with facet_counts and pagination.
      const browseRes = await client.search<DemoCard>({
        sort: "title",
        exclude_hidden: true,
        facets_requested: ["tags", "rating"],
      })

      // Item-to-item similar from the safe seed (returns empty because hidden is excluded and r18 is blocked by forced_filters).
      const simRes = await client.similar<DemoCard>({
        system: "contentkit",
        type: "gallery",
        id: `${runPrefix}_safe`,
        exclude_hidden: true,
      })

      // Verify identity locking rejects spoofing another user_id with 403.
      let spoofStatus = 0
      try {
        await client.recommend({ user_id: "00000000-0000-4000-8000-000000000001" })
      } catch (err) {
        spoofStatus = (err as { status?: number }).status ?? -1
      }

      return {
        tokenCalls,
        searchIds: searchRes.items.map((it) => it.id),
        searchTotal: searchRes.total,
        searchHasMore: searchRes.has_more,
        searchBadge: searchRes.items[0]?.card?.badge ?? "",
        recIds: recRes.items.map((it) => it.id),
        rankIds: rankRes.items.map((it) => it.id),
        browseIds: browseRes.items.map((it) => it.id),
        browseTotal: browseRes.total,
        browseTagFacet: browseRes.facet_counts?.tags ?? [],
        simIds: simRes.items.map((it) => it.id),
        simTotal: simRes.total,
        spoofStatus,
      }
    },
    { userId: alice, runPrefix: prefix }
  )

  // First call got expired token -> 401 -> retried once with fresh token -> subsequent calls reused cache!
  expect(outcome.tokenCalls).toBe(2)
  expect(outcome.searchIds).toEqual([`${prefix}_safe`])
  expect(outcome.searchTotal).toBe(1)
  expect(outcome.searchHasMore).toBe(false)
  expect(outcome.searchBadge).toBe("safe")
  expect(outcome.recIds).toEqual([`${prefix}_safe`])
  expect(outcome.rankIds).toEqual([`${prefix}_safe`])
  expect(outcome.browseIds).toEqual([`${prefix}_safe`])
  expect(outcome.browseTotal).toBe(1)
  expect(outcome.browseTagFacet).toEqual([{ value: "sci-fi", count: 1 }])
  expect(outcome.simIds).toEqual([])
  expect(outcome.simTotal).toBe(0)
  expect(outcome.spoofStatus).toBe(403)
})

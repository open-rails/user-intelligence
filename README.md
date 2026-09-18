# user-intelligence

The optional AI layer behind [ContentKit](https://github.com/open-rails/contentkit)'s
ports. ContentKit is deterministic and links no provider; this library is what a
host adds when it wants semantic search, screened comments, grouped free-text
poll answers or (later) support assist. Each module owns its own tables in a
`user_intelligence` schema and works on its own.

| Module | Implements | Owns |
| --- | --- | --- |
| `embed` | a neutral document sink; **its own** semantic query API | pgvector `halfvec` index, model registry, backfill worker |
| `moderate` | ContentKit's `ContentModerator` | submissions, an append-only verdict ledger, the review queue, description proposals, operator issues |
| `classify` | ContentKit's `AnswerClassifier` | versioned answer groups and assignments |
| `privacy` | ContentKit's `PrivateDataEraser` | erase-by-subject across every module |

`assist` (support conversations) is not built yet.

## Using it

```go
ui, err := intelligence.New(intelligence.Config{
    Pool: pool, Schema: "user_intelligence", Tenant: "doujins",
    Provider:  provider.Config{BaseURL: "https://api.deepinfra.com/v1/openai", APIKey: key, Provider: "deepinfra"},
    ChatModel: "qwen-3-next-80b-instruct",
    Moderate:  &intelligence.ModerateConfig{Applier: hostDescriptions{}},
    Classify:  &intelligence.ClassifyConfig{},
    Embed: &intelligence.EmbedConfig{
        Models:      []embed.Model{{Name: "qwen-3-embedding-4b", Dims: 2560}},
        Eligibility: hostEligibility{},
    },
    Operator: intelligence.OperatorFunc(adminIdentity),
})

// migrate step (independent of ContentKit's lineages)
intelligence.Migrate(ctx, db, "user_intelligence")
ui.Prepare(ctx) // register models, build the vector indexes

// register on ContentKit
content.New(ctx, content.Options{
    ...,
    Moderator:         ui.ContentModerator(),
    Classifier:        ui.AnswerClassifier(),
    PrivateDataEraser: ui.Privacy(), // required: these ports retain data
})

go ui.Worker().Run(ctx)            // embedding backfill
mux.Handle("/admin/intelligence/", http.StripPrefix("/admin/intelligence", ui.Handler()))
```

Semantic results are this library's own API (`ui.Index().Search`), never
ContentKit's. Combining them with keyword results is the host's job. Every
result passes the host's `Eligibility` port first; there is no way to turn that
off.

## Rules the code enforces

- **Auto-reject is rare.** A model reject only stands above the namespace's
  confidence floor, with a reason the author reads. Anything ambiguous, and
  every provider failure, is `review`.
- **Human decisions are data.** Resolving a held item appends a verdict row
  beside the automatic one; the disagreements become the next few-shot set.
- **Description edits are fenced.** A proposal is a diff against a subject
  revision and applies only while that revision is current — the host's
  `ProposalApplier` does the compare-and-set.
- **The provider sees text and an opaque subject id.** Nothing else. Every
  model output records its model and prompt version; prompts are versioned
  files and changing one without a version bump fails a test.

## Tests

Integration tests run against real Postgres with pgvector. Set
`USER_INTELLIGENCE_TEST_URL` to reuse a database, or let testcontainers start
one:

```bash
go test ./... -count=1 -race -p 2
USER_INTELLIGENCE_TEST_IMAGE=my/pgvector:18 go test ./embed -count=1
```

Provider calls are exercised through the real HTTP client against
`provider/providertest`, which enforces the OpenAI wire contract and replays
recorded real provider responses. The live tests are opt-in and refresh those
recordings:

```bash
USER_INTELLIGENCE_LIVE_PROVIDERS=deepinfra \
USER_INTELLIGENCE_LIVE_API_KEY=... \
  go test ./provider -run Live -count=1 [-update]
```

// The browser tests' host page. Signing in is a stand-in: the user ID is the
// bearer credential the fixture server's Identify accepts, kept for the tab.
import { StrictMode, useMemo, useState, useSyncExternalStore } from "react"
import { createRoot } from "react-dom/client"
import "../../src/styles.css"
import {
  EmailAnalyticsDashboard,
  FeedbackBox,
  FunnelsAdmin,
  NotificationBell,
  NotificationInbox,
  PollsAdmin,
  SearchAndEventsDashboard,
  createDiscoveryClient,
  createEmailAnalyticsClient,
  createEventTracker,
  createFunnelsAdminClient,
  createInboxClient,
  createPollsAdminClient,
  createSearchAndEventsAnalyticsClient,
  useEventTracker,
  useNotificationInbox,
  useNotificationUnread,
  type DiscoveryClient,
  type DiscoveryClientOptions,
  type EventTracker,
  type InboxClient,
} from "../../src/index.js"

let user = sessionStorage.getItem("uii-user")
const listeners = new Set<() => void>()
const session = {
  subscribe(listener: () => void) {
    listeners.add(listener)
    return () => {
      listeners.delete(listener)
    }
  },
  get: () => user,
  set(next: string | null) {
    user = next
    if (next) sessionStorage.setItem("uii-user", next)
    else sessionStorage.removeItem("uii-user")
    for (const listener of listeners) listener()
  },
}

declare global {
  interface Window {
    uii: {
      client: InboxClient
      events: EventTracker
      createDiscoveryClient(options: DiscoveryClientOptions): DiscoveryClient
      signIn(id: string): void
      signOut(): void
    }
  }
}

const params = new URLSearchParams(location.search)

function Probe({ client }: { client: InboxClient }) {
  const inbox = useNotificationInbox(client)
  return (
    <>
      <output data-testid="notification-count">{inbox.items.length}</output>
      <output data-testid="notification-first">{inbox.items[0]?.id ?? ""}</output>
    </>
  )
}

function UnreadProbe({ client }: { client: InboxClient }) {
  const { unread } = useNotificationUnread(client)
  return <output data-testid="unread-probe">{String(unread)}</output>
}

function Feedback({ client }: { client: InboxClient }) {
  const [submitted, setSubmitted] = useState("")
  // The probe sits outside the box: <output> is a status role too.
  return (
    <>
      <div data-testid="feedback">
        <FeedbackBox
          client={client}
          prompt="cancellation"
          subject={{ system: "openrails", type: "subscription", id: "sub_browser" }}
          messages={{ feedbackLabel: "Why are you canceling?" }}
          onSubmitted={(answer) => setSubmitted(answer.id)}
        />
      </div>
      <output data-testid="feedback-submitted">{submitted}</output>
    </>
  )
}

function EventsAutoIdentify({ tracker, userId }: { tracker: EventTracker; userId: string | null }) {
  useEventTracker(tracker, { userId, authenticated: Boolean(userId) })
  return <output data-testid="events-anonymous-id">{tracker.getAnonymousId()}</output>
}

function App() {
  const current = useSyncExternalStore(session.subscribe, session.get)
  // One client per signed-in user.
  const client = useMemo(
    () =>
      createInboxClient({
        baseUrl: "/api/inbox",
        headers: (): Record<string, string> => (current ? { Authorization: `Bearer ${current}` } : {}),
      }),
    [current]
  )
  const analyticsClient = useMemo(
    () =>
      createEmailAnalyticsClient({
        baseUrl: "/api/admin/email-analytics",
        headers: (): Record<string, string> => (current ? { Authorization: `Bearer ${current}` } : {}),
      }),
    [current]
  )
  const pollsAdminClient = useMemo(
    () =>
      createPollsAdminClient({
        baseUrl: "/api/admin/user-polls",
        headers: (): Record<string, string> => (current ? { Authorization: `Bearer ${current}` } : {}),
      }),
    [current]
  )
  const funnelsAdminClient = useMemo(
    () =>
      createFunnelsAdminClient({
        baseUrl: "/api/admin/journey",
        headers: (): Record<string, string> => (current ? { Authorization: `Bearer ${current}` } : {}),
      }),
    [current]
  )
  const searchAndEventsClient = useMemo(
    () =>
      createSearchAndEventsAnalyticsClient({
        baseUrl: "/api/admin/search-analytics",
        headers: (): Record<string, string> => (current ? { Authorization: `Bearer ${current}` } : {}),
      }),
    [current]
  )
  const eventsTracker = useMemo(
    () =>
      createEventTracker({
        baseUrl: "/api/v1",
        headers: (): Record<string, string> => (current ? { Authorization: `Bearer ${current}` } : {}),
      }),
    [current]
  )
  window.uii = {
    client,
    events: eventsTracker,
    createDiscoveryClient,
    signIn: (id) => session.set(id),
    signOut: () => session.set(null),
  }
  return (
    <main>
      <output data-testid="session-user">{current ?? ""}</output>
      {params.has("events") && <EventsAutoIdentify tracker={eventsTracker} userId={current} />}
      {params.has("notifications") && <Probe client={client} />}
      {params.has("unread-probe") && <UnreadProbe client={client} />}
      {params.has("feedback") && <Feedback key={current} client={client} />}
      {params.has("email-analytics") && (
        <div data-testid="email-analytics">
          <EmailAnalyticsDashboard client={analyticsClient} initialRange="30d" />
        </div>
      )}
      {params.has("polls-admin") && (
        <div data-testid="polls-admin">
          <PollsAdmin
            client={pollsAdminClient}
            languages={["en", "ja"]}
            initialPageSize={Number(params.get("page-size")) || 2}
            pageSizeOptions={[2, 10, 25]}
          />
        </div>
      )}
      {params.has("funnels-admin") && (
        <div data-testid="funnels-admin">
          <FunnelsAdmin
            client={funnelsAdminClient}
            canEdit={current !== "viewer"}
          />
        </div>
      )}
      {params.has("search-and-events") && (
        <div data-testid="search-and-events">
          <SearchAndEventsDashboard client={searchAndEventsClient} initialRange="30d" />
        </div>
      )}
      {params.has("notification-widgets") && (
        <>
          <NotificationBell client={client} renderItem={(item) => <p>{item.origin.id}</p>} />
          <div data-testid="notification-inbox">
            <NotificationInbox
              client={client}
              pageSize={Number(params.get("page-size")) || 1}
              onSignIn={() => {}}
              renderItem={params.has("notification-default") ? () => null : (item) => <p>{item.origin.id}</p>}
            />
          </div>
        </>
      )}
    </main>
  )
}

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <App />
  </StrictMode>
)

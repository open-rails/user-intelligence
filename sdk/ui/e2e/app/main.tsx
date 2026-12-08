// The browser tests' host page. Signing in is a stand-in: the user ID is the
// bearer credential the fixture server's Identify accepts, kept for the tab.
import { StrictMode, useMemo, useState, useSyncExternalStore } from "react"
import { createRoot } from "react-dom/client"
import "../../src/styles.css"
import {
  EmailAnalyticsDashboard,
  FeedbackBox,
  NotificationBell,
  NotificationInbox,
  createEmailAnalyticsClient,
  createInboxClient,
  useNotificationInbox,
  useNotificationUnread,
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
    uii: { client: InboxClient; signIn(id: string): void; signOut(): void }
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
  window.uii = { client, signIn: (id) => session.set(id), signOut: () => session.set(null) }
  return (
    <main>
      <output data-testid="session-user">{current ?? ""}</output>
      {params.has("notifications") && <Probe client={client} />}
      {params.has("unread-probe") && <UnreadProbe client={client} />}
      {params.has("feedback") && <Feedback key={current} client={client} />}
      {params.has("email-analytics") && (
        <div data-testid="email-analytics">
          <EmailAnalyticsDashboard client={analyticsClient} initialRange="30d" />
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

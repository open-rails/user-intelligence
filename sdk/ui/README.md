# @openrails/user-intelligence-ui

The User Intelligence customer inbox and feedback box in the browser: a framework-free client, React hooks and themeable `NotificationInbox`, `NotificationBell` and `FeedbackBox` components. It talks to the `inbox` handler a host mounts and needs no auth library: pass the base URL and the host's authenticating `fetch` or headers.

```sh
npm install @openrails/user-intelligence-ui
```

```tsx
import "@openrails/user-intelligence-ui/styles.css"
import { createInboxClient, NotificationBell } from "@openrails/user-intelligence-ui"

const client = useMemo(() => createInboxClient({ baseUrl: "/api/inbox", fetch: auth.fetch }), [userId])
<NotificationBell client={client} appearance={{ theme: "inherit" }} />
```

A notification's `data` is the producer's and passes through unescaped: a `renderItem` must never inject its HTML unsanitized (`dangerouslySetInnerHTML`, `innerHTML`, `href` from data). The default view renders `data.title` and `data.message` as text.

Exports, theming and the routes behind them: [the repository README](https://github.com/open-rails/user-intelligence#ui-package).

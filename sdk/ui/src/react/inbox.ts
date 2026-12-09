import { useEffect, useMemo, useSyncExternalStore } from "react"
import type { InboxClient } from "../client/client.js"
import type { NotificationItem, NotificationPage } from "../client/types.js"
import { createResource } from "./resource.js"
import { useWake } from "./wake.js"

export interface NotificationInboxOptions {
  /** Items per page; 20 by default. */
  pageSize?: number
  unread?: boolean
  /** The archive instead of the inbox. */
  dismissed?: boolean
}

// The server's largest page.
const MAX_PAGE = 100

function inboxResource(client: InboxClient, options: NotificationInboxOptions) {
  const pageSize = options.pageSize ?? 20
  // How many items the view has asked for; a reload reads that many again.
  let shown = pageSize
  const list = (limit: number, cursor: string | undefined, signal: AbortSignal) =>
    client.list({ limit, unread: options.unread, dismissed: options.dismissed, cursor }, signal)
  const resource = createResource<NotificationPage>(async (signal) => {
    const items = new Map<string, NotificationItem>()
    let cursor: string | undefined
    for (let wanted = shown; wanted > 0; wanted -= MAX_PAGE) {
      const page = await list(Math.min(wanted, MAX_PAGE), cursor, signal)
      for (const item of page.items) items.set(item.id, item)
      cursor = page.next_cursor || undefined
      if (!cursor) break
    }
    return { items: [...items.values()], next_cursor: cursor ?? "", has_more: Boolean(cursor) }
  })
  return {
    ...resource,
    // Reads the next page only and appends it.
    loadMore: () => {
      const snapshot = resource.getSnapshot()
      if (snapshot.loading || !snapshot.data?.next_cursor) return Promise.resolve()
      return resource.extend(async (current, signal) => {
        const page = await list(pageSize, current.next_cursor, signal)
        shown += pageSize
        const items = new Map(current.items.map((item) => [item.id, item]))
        for (const item of page.items) items.set(item.id, item)
        return { items: [...items.values()], next_cursor: page.next_cursor, has_more: page.has_more ?? Boolean(page.next_cursor) }
      })
    },
  }
}

function useInbox(client: InboxClient, options: NotificationInboxOptions) {
  const { pageSize, unread, dismissed } = options
  const resource = useMemo(
    () => inboxResource(client, { pageSize, unread, dismissed }),
    [client, pageSize, unread, dismissed]
  )
  const snapshot = useSyncExternalStore(resource.subscribe, resource.getSnapshot, resource.getSnapshot)
  useEffect(() => {
    resource.ensure()
    return () => resource.stop()
  }, [resource])
  useEffect(() => client.subscribe(() => void resource.reload()), [client, resource])
  const signedOut = snapshot.error?.code === "unauthenticated"
  const error = signedOut ? null : snapshot.error
  const settled = snapshot.data !== null || snapshot.error !== null
  return {
    resource,
    state: {
      items: signedOut ? [] : (snapshot.data?.items ?? []),
      /** The server answered 401: no one is signed in. */
      signedOut,
      loading: !settled || snapshot.loading,
      loadingMore: snapshot.loading && Boolean(snapshot.data?.items.length),
      error,
      hasMore: !signedOut && Boolean(snapshot.data?.next_cursor),
      /** Every view on this client reads again. */
      reload: client.refresh,
      loadMore: resource.loadMore,
      setRead: client.setRead,
      setDismissed: client.setDismissed,
    },
  }
}

/** A cursor-paged inbox of the client's user. */
export function useNotificationInbox(client: InboxClient, options: NotificationInboxOptions = {}) {
  return useInbox(client, options).state
}

/**
 * Whether unread items exist: a bounded indicator, not a guessed count. It
 * reads again when the page is shown, focused or back online, and after any
 * view's change; reload reads it alone.
 */
export function useNotificationUnread(client: InboxClient) {
  const { resource, state } = useInbox(client, { unread: true, pageSize: 1 })
  useWake(() => void resource.reload(), !state.signedOut)
  return {
    unread: state.items.length > 0,
    signedOut: state.signedOut,
    loading: state.loading,
    error: state.error,
    reload: resource.reload,
  }
}

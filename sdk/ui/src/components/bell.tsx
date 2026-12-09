import { Popover } from "@base-ui/react/popover"
import { useEffect, useRef } from "react"
import { rootProps } from "../appearance.js"
import { useNotificationUnread } from "../react/inbox.js"
import { NotificationInbox } from "./inbox.js"
import { BellIcon, useMessages, type NotificationInboxProps } from "./shared.js"

export type NotificationBellProps = NotificationInboxProps

/**
 * A keyboard-accessible inbox popover. Its dot means unread items exist, not
 * a guessed count; it reads again on open, when the page is shown or
 * focused, and after a change. It renders nothing while signed out.
 */
export function NotificationBell({ client, className, onError, appearance, messages, ...inbox }: NotificationBellProps) {
  const t = useMessages(messages)
  const unread = useNotificationUnread(client)
  const onErrorRef = useRef(onError)
  useEffect(() => {
    onErrorRef.current = onError
  }, [onError])
  useEffect(() => {
    if (unread.error) onErrorRef.current?.(unread.error)
  }, [unread.error])
  if (unread.signedOut) return null
  return (
    <Popover.Root
      onOpenChange={(open) => {
        if (open) void unread.reload()
      }}
    >
      <span {...rootProps(appearance, className)} data-uii="notification-bell">
        <Popover.Trigger className="uii-button uii-icon uii-bell" aria-label={unread.unread ? t.unreadLabel : t.title}>
          <BellIcon />
          {unread.unread && <span className="uii-dot" aria-hidden="true" data-uii="notification-unread" />}
        </Popover.Trigger>
      </span>
      <Popover.Portal>
        {/* A styling root of its own: the popup renders in a portal. */}
        <Popover.Positioner {...rootProps(appearance, "uii-positioner")} sideOffset={8} align="end">
          <Popover.Popup className="uii-popup" aria-label={t.title}>
            <NotificationInbox {...inbox} client={client} appearance={appearance} messages={messages} onError={onError} />
          </Popover.Popup>
        </Popover.Positioner>
      </Popover.Portal>
    </Popover.Root>
  )
}

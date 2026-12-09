import { useEffect, useRef } from "react"
import type { EventTracker } from "../events.js"

export interface UseEventTrackerOptions {
  /** Authenticated user's stable ID, when signed in. */
  userId?: string | null
  /** Whether the viewer is currently authenticated; defaults to Boolean(userId). */
  authenticated?: boolean
}

/**
 * Automatically invokes tracker.identify() once per authenticated session when
 * the viewer transitions to authenticated, stitching trailing anonymous events
 * to the signed-in user. Transport errors are swallowed so telemetry never
 * disrupts the host UI.
 */
export function useEventTracker(tracker: EventTracker, options: UseEventTrackerOptions = {}): EventTracker {
  const userId = options.userId?.trim() || null
  const authenticated = options.authenticated ?? Boolean(userId)
  const identifiedRef = useRef<{ tracker: EventTracker; key: string } | null>(null)

  useEffect(() => {
    if (!authenticated) {
      identifiedRef.current = null
      return
    }
    const key = userId ?? "__authenticated__"
    if (identifiedRef.current?.tracker === tracker && identifiedRef.current.key === key) {
      return
    }
    identifiedRef.current = { tracker, key }
    void Promise.resolve(tracker.identify()).catch(() => {
      // Never surface unhandled rejections from passive identify stitching.
    })
  }, [tracker, authenticated, userId])

  return tracker
}

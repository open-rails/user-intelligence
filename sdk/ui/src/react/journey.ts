import { useEffect, useMemo, useRef } from "react"
import { createJourneyTracker, type JourneyTracker, type JourneyTrackerOptions } from "../journey.js"

/**
 * Returns a memoized JourneyTracker bound to baseUrl/storage while always
 * reading the latest getAccessToken and fetch callbacks without recreating the
 * tracker on every render.
 */
export function useJourneyTracker(options: JourneyTrackerOptions): JourneyTracker {
  const { baseUrl, storage, storageKey, getAccessToken, fetch: fetchImpl } = options
  const callbacks = useRef({ getAccessToken, fetch: fetchImpl })

  useEffect(() => {
    callbacks.current = { getAccessToken, fetch: fetchImpl }
  }, [getAccessToken, fetchImpl])

  return useMemo(
    () =>
      createJourneyTracker({
        baseUrl,
        storage,
        storageKey,
        getAccessToken: () => callbacks.current.getAccessToken?.(),
        fetch: (input, init) => {
          const fn = callbacks.current.fetch ?? globalThis.fetch
          return fn(input, init)
        },
      }),
    [baseUrl, storage, storageKey]
  )
}

import { useCallback, useRef, useState } from "react"
import { type InboxError, toInboxError } from "../client/errors.js"

// Single-flight async runner: busy/error state, errors normalized, never throws.
export function useTask() {
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<InboxError | null>(null)
  const inflight = useRef(false)

  const run = useCallback(async <T>(fn: () => Promise<T>): Promise<T | undefined> => {
    if (inflight.current) return undefined
    inflight.current = true
    setBusy(true)
    setError(null)
    try {
      return await fn()
    } catch (err) {
      setError(toInboxError(err))
      return undefined
    } finally {
      inflight.current = false
      setBusy(false)
    }
  }, [])

  return { busy, error, run }
}

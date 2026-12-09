import { useCallback, useEffect, useRef, useState } from "react"
import { type InboxError, toInboxError } from "../client/errors.js"

// Single-flight async runner: busy/error state, errors normalized, never throws.
export function useTask() {
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<InboxError | null>(null)
  const inflight = useRef(false)
  const generation = useRef(0)

  const reset = useCallback(() => {
    generation.current += 1
    inflight.current = false
    setBusy(false)
    setError(null)
  }, [])

  const run = useCallback(async <T>(fn: () => Promise<T>): Promise<T | undefined> => {
    if (inflight.current) return undefined
    const gen = generation.current
    inflight.current = true
    setBusy(true)
    setError(null)
    try {
      return await fn()
    } catch (err) {
      if (generation.current === gen) {
        setError(toInboxError(err))
      }
      return undefined
    } finally {
      if (generation.current === gen) {
        inflight.current = false
        setBusy(false)
      }
    }
  }, [])

  useEffect(() => {
    return () => {
      generation.current += 1
    }
  }, [])

  return { busy, error, run, reset }
}

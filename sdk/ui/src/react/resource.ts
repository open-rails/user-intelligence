import { InboxError, toInboxError } from "../client/errors.js"

export type ResourceSnapshot<T> = {
  data: T | null
  error: InboxError | null
  loading: boolean
}

// One shared fetch. A newer load aborts and supersedes an older one; a
// superseded or stopped load never lands.
export function createResource<T>(load: (signal: AbortSignal) => Promise<T>) {
  let snap: ResourceSnapshot<T> = { data: null, error: null, loading: false }
  let controller: AbortController | null = null
  let started = false
  const listeners = new Set<() => void>()
  const set = (next: Partial<ResourceSnapshot<T>>) => {
    snap = { ...snap, ...next }
    for (const l of listeners) l()
  }

  const run = (job: (signal: AbortSignal) => Promise<T>): Promise<void> => {
    controller?.abort()
    const ctl = new AbortController()
    controller = ctl
    started = true
    set({ loading: true })
    return job(ctl.signal).then(
      (data) => {
        if (controller !== ctl) return
        controller = null
        set({ data, error: null, loading: false })
      },
      (err: unknown) => {
        if (controller !== ctl) return
        controller = null
        set({ error: toInboxError(err), loading: false })
      }
    )
  }

  return {
    subscribe(listener: () => void) {
      listeners.add(listener)
      return () => {
        listeners.delete(listener)
      }
    },
    getSnapshot: () => snap,
    // Loads unless already loaded or loading.
    ensure() {
      if (!started) void run(load)
    },
    // Abandons any load and forgets the data.
    stop() {
      controller?.abort()
      controller = null
      started = false
      if (snap.data !== null || snap.error !== null || snap.loading) set({ data: null, error: null, loading: false })
    },
    reload(): Promise<void> {
      return started ? run(load) : Promise.resolve()
    },
    // Derives new data from the loaded data (e.g. appends a page), keeping it
    // shown meanwhile; a reload supersedes it.
    extend(job: (current: T, signal: AbortSignal) => Promise<T>) {
      const current = snap.data
      if (!started || current === null) return Promise.resolve()
      return run((signal) => job(current, signal))
    },
  }
}

export type Resource<T> = ReturnType<typeof createResource<T>>

export interface BaseClientOptions {
  /** Base URL where the User Intelligence handler or standalone server is mounted. */
  baseUrl: string
  /** Custom fetch implementation; defaults to globalThis.fetch. */
  fetch?: typeof fetch
  /** Extra headers for every request; a function is read per request. */
  headers?: HeadersInit | (() => HeadersInit | Promise<HeadersInit>)
  /** Returns a bearer access token for the signed-in user or operator. */
  getAccessToken?: () => string | null | undefined | Promise<string | null | undefined>
  /** Optional API key (e.g. ingest key) sent as Authorization: Bearer when no access token is present. */
  apiKey?: string
}

export async function resolveClientHeaders(
  options: Pick<BaseClientOptions, "headers" | "getAccessToken" | "apiKey">,
  hasBody: boolean
): Promise<{ headers: Headers; userAuthenticated: boolean }> {
  const extra = typeof options.headers === "function" ? await options.headers() : options.headers
  const headers = new Headers(extra)
  headers.set("Accept", "application/json")
  if (hasBody) headers.set("Content-Type", "application/json")

  let userAuthenticated = headers.has("Authorization")
  if (options.getAccessToken) {
    const token = await options.getAccessToken()
    if (token && token.trim() !== "") {
      headers.set("Authorization", `Bearer ${token.trim()}`)
      userAuthenticated = true
    }
  }
  if (!headers.has("Authorization") && options.apiKey && options.apiKey.trim() !== "") {
    headers.set("Authorization", `Bearer ${options.apiKey.trim()}`)
  }
  return { headers, userAuthenticated }
}

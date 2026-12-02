import type { CSSProperties } from "react"

/**
 * light and dark force a palette, auto follows the OS, inherit reads the
 * host's shadcn tokens (--background, --primary, …) and its .dark class.
 */
export type InboxTheme = "light" | "dark" | "auto" | "inherit"

/** Raw CSS values applied as --uii-* custom properties on each root. */
export interface InboxVariables {
  background?: string
  foreground?: string
  muted?: string
  mutedForeground?: string
  primary?: string
  primaryForeground?: string
  accent?: string
  border?: string
  ring?: string
  destructive?: string
  radius?: string
  fontFamily?: string
}

export interface InboxAppearance {
  theme?: InboxTheme
  variables?: InboxVariables
}

const kebab = (k: string) => k.replace(/[A-Z]/g, (c) => "-" + c.toLowerCase())

// The props a styling root carries: the scope class, theme and variables.
export function rootProps(appearance: InboxAppearance | undefined, className?: string) {
  const style: Record<string, string> = {}
  for (const [key, value] of Object.entries(appearance?.variables ?? {})) {
    if (value) style[key === "fontFamily" ? "--uii-font" : `--uii-${kebab(key)}`] = value
  }
  return {
    className: className ? `uii ${className}` : "uii",
    "data-uii-theme": appearance?.theme ?? "auto",
    style: style as CSSProperties,
  }
}

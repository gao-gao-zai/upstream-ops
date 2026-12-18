// Vite's base scopes every embedded request to the protected NewAPI bridge.
// Standalone builds retain '/' without changing API semantics.
export function appPath(path: string): string {
  return `${import.meta.env.BASE_URL.replace(/\/$/, '')}/${path.replace(/^\//, '')}`
}

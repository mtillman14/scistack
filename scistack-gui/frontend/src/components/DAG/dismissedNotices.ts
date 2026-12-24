/**
 * The canvas notices the user answered "Got it" to, by signature, kept across
 * reloads and tab switches. The signature names what the notice is about, so a
 * new problem still opens one.
 */

const KEY = 'scistack.dismissedNotices'
const KEEP = 200

export function readDismissed(): Set<string> {
  try {
    const stored: unknown = JSON.parse(window.localStorage.getItem(KEY) ?? '[]')
    return new Set(Array.isArray(stored) ? stored.map(String) : [])
  } catch {
    return new Set() // no storage, or not ours: ask again
  }
}

export function storeDismissed(signatures: Set<string>): void {
  try {
    window.localStorage.setItem(KEY, JSON.stringify([...signatures].slice(-KEEP)))
  } catch {
    // Remembered until the page closes.
  }
}

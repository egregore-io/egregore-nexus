// Viewport mode for the web console. Below 640 px the console switches to its phone layout
// (bottom tab bar + stack navigation, see `AppShell`); at desktop widths the three-column shell
// is unchanged. One media query, read through `matchMedia`, so CSS and JS agree.
import { useSyncExternalStore } from "react";

export const PHONE_MEDIA_QUERY = "(max-width: 639px)";

function mediaList(): MediaQueryList | null {
  if (typeof window === "undefined" || typeof window.matchMedia !== "function") return null;
  return window.matchMedia(PHONE_MEDIA_QUERY);
}

function subscribe(onChange: () => void): () => void {
  const list = mediaList();
  if (!list) return () => {};
  if (typeof list.addEventListener === "function") {
    list.addEventListener("change", onChange);
    return () => list.removeEventListener("change", onChange);
  }
  list.addListener?.(onChange);
  return () => list.removeListener?.(onChange);
}

/** True at phone widths. Server render and browsers without `matchMedia` get the desktop shell. */
export function useIsPhone(): boolean {
  return useSyncExternalStore(
    subscribe,
    () => mediaList()?.matches ?? false,
    () => false,
  );
}

/**
 * The phone's stack base: the history index of the list screen a conversation was pushed from.
 * Back returns there in one step, so a rename (a new URL for the same conversation) or any other
 * in-conversation navigation never leaves an old conversation entry to land on. Unset for a
 * direct link, where Back replaces the entry with the list instead.
 */
let phoneListIndex: number | null = null;

export function setPhoneListIndex(index: number | null): void {
  phoneListIndex = index;
}

export function phoneListHistoryIndex(): number | null {
  return phoneListIndex;
}

/** The TanStack history index of the current entry (0 when unknown). */
export function historyIndexOf(state: unknown): number {
  const raw = (state as { __TSR_index?: unknown } | null)?.__TSR_index;
  return typeof raw === "number" ? raw : 0;
}

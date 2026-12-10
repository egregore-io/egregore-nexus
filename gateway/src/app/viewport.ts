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

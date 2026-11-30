import { useEffect, useState, type RefObject } from 'react';

export const TILE_VISIBILITY_ROOT_MARGIN = '200px';

export type TileVisibilityObserver = Pick<IntersectionObserver, 'observe' | 'disconnect'>;
export type TileVisibilityObserverFactory = (
  callback: IntersectionObserverCallback,
  options?: IntersectionObserverInit,
) => TileVisibilityObserver;

const defaultObserverFactory = (): TileVisibilityObserverFactory | undefined =>
  typeof IntersectionObserver === 'function'
    ? (callback, options) => new IntersectionObserver(callback, options)
    : undefined;

/**
 * Observe a tile container and invoke `onVisible` once when it intersects the
 * viewport (expanded by `rootMargin`). Falls back to immediate visibility when
 * `IntersectionObserver` is unavailable or `eager` is set.
 */
export function observeTileVisibility(
  element: Element | null,
  onVisible: () => void,
  {
    eager = false,
    rootMargin = TILE_VISIBILITY_ROOT_MARGIN,
    createObserver = defaultObserverFactory(),
  }: {
    eager?: boolean;
    rootMargin?: string;
    createObserver?: TileVisibilityObserverFactory;
  } = {},
): () => void {
  if (eager || !createObserver) {
    onVisible();
    return () => {};
  }
  if (!element) return () => {};
  let triggered = false;
  const observer = createObserver(
    (entries) => {
      if (
        !triggered &&
        entries.some((entry) => entry.isIntersecting || entry.intersectionRatio > 0)
      ) {
        triggered = true;
        observer.disconnect();
        onVisible();
      }
    },
    { rootMargin },
  );
  observer.observe(element);
  return () => observer.disconnect();
}

/**
 * Latch a tile to active once it enters (or approaches) the viewport, or when
 * forced eager (e.g. PNG export or presentation mode). Falls back to visible
 * immediately when `IntersectionObserver` is unavailable.
 */
export function useTileVisibility(
  ref: RefObject<Element | null>,
  eager = false,
  rootMargin = TILE_VISIBILITY_ROOT_MARGIN,
): boolean {
  const [seen, setSeen] = useState(() => eager || typeof IntersectionObserver !== 'function');
  useEffect(() => {
    if (seen) return;
    return observeTileVisibility(ref.current, () => setSeen(true), { eager, rootMargin });
  }, [seen, eager, ref, rootMargin]);
  return seen || eager;
}

import { renderToStaticMarkup } from 'react-dom/server';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { AppContext } from '../../app/AppProvider';
import { createLimiter } from '../../lib/concurrency';
import { createDemoClient } from '../../lib/demo';
import { DashboardTile } from './DashboardTile';
import { DASHBOARD_QUERY_CONCURRENCY } from './queries';
import {
  TILE_VISIBILITY_ROOT_MARGIN,
  observeTileVisibility,
  type TileVisibilityObserverFactory,
} from './tileVisibility';
import valueTile from './__fixtures__/query-value/query-value.json';

afterEach(() => vi.unstubAllGlobals());

function renderTile(eager?: boolean) {
  const client = createDemoClient();
  return renderToStaticMarkup(
    <MemoryRouter>
      <AppContext.Provider
        value={{
          client,
          mode: 'demo',
          session: 0,
          needsLogin: false,
          identity: undefined,
          demoEnabled: true,
          setMode: () => {},
        }}
      >
        <DashboardTile
          tile={valueTile}
          layout={{ x: 0, y: 0, w: 6, h: 4 }}
          dashboardId="dash-1"
          variables={[]}
          values={{}}
          range="1h"
          bounds={{
            startTime: '2026-10-10T00:00:00.000Z',
            endTime: '2026-10-10T01:00:00.000Z',
          }}
          anchor={Date.parse('2026-10-10T01:00:00.000Z')}
          revision={0}
          ready
          writable={false}
          promqlAlerts={false}
          limit={createLimiter(DASHBOARD_QUERY_CONCURRENCY)}
          eager={eager}
          first
          last
          onAction={() => {}}
        />
      </AppContext.Provider>
    </MemoryRouter>,
  );
}

describe('dashboard tile lazy-loading visibility', () => {
  it('activates immediately when IntersectionObserver is unavailable', () => {
    const onVisible = vi.fn();
    const cleanup = observeTileVisibility({} as Element, onVisible, {
      createObserver: undefined,
    });
    expect(onVisible).toHaveBeenCalledTimes(1);
    expect(() => cleanup()).not.toThrow();

    // In Node/jsdom without IntersectionObserver, DashboardTile is immediately active.
    const markup = renderTile();
    expect(markup).not.toContain('data-tile-deferred="true"');
  });

  it('defers off-screen tiles until IntersectionObserver reports intersection, then latches active', () => {
    let observedElement: Element | undefined;
    let observerCallback: IntersectionObserverCallback | undefined;
    let observerOptions: IntersectionObserverInit | undefined;
    const disconnect = vi.fn();
    const observe = vi.fn((element: Element) => {
      observedElement = element;
    });
    const createObserver: TileVisibilityObserverFactory = (callback, options) => {
      observerCallback = callback;
      observerOptions = options;
      return { observe, disconnect };
    };
    const element = {} as Element;
    const onVisible = vi.fn();

    const cleanup = observeTileVisibility(element, onVisible, { createObserver });
    expect(observerOptions).toEqual({ rootMargin: TILE_VISIBILITY_ROOT_MARGIN });
    expect(TILE_VISIBILITY_ROOT_MARGIN).toBe('200px');
    expect(observedElement).toBe(element);
    expect(onVisible).not.toHaveBeenCalled();

    // Non-intersecting reports keep the tile deferred.
    observerCallback?.(
      [{ isIntersecting: false, intersectionRatio: 0 } as IntersectionObserverEntry],
      {} as IntersectionObserver,
    );
    expect(onVisible).not.toHaveBeenCalled();
    expect(disconnect).not.toHaveBeenCalled();

    // Intersecting report activates the tile once and disconnects the observer.
    observerCallback?.(
      [{ isIntersecting: true, intersectionRatio: 0.25 } as IntersectionObserverEntry],
      {} as IntersectionObserver,
    );
    expect(onVisible).toHaveBeenCalledTimes(1);
    expect(disconnect).toHaveBeenCalledTimes(1);

    // Subsequent intersection notifications do not fire again.
    observerCallback?.(
      [{ isIntersecting: true, intersectionRatio: 1 } as IntersectionObserverEntry],
      {} as IntersectionObserver,
    );
    expect(onVisible).toHaveBeenCalledTimes(1);
    cleanup();
  });

  it('disconnects the observer on unmount before the tile becomes visible', () => {
    const disconnect = vi.fn();
    const observe = vi.fn();
    const onVisible = vi.fn();
    const cleanup = observeTileVisibility({} as Element, onVisible, {
      createObserver: () => ({ observe, disconnect }),
    });
    expect(observe).toHaveBeenCalledTimes(1);
    expect(onVisible).not.toHaveBeenCalled();
    cleanup();
    expect(disconnect).toHaveBeenCalledTimes(1);
    expect(onVisible).not.toHaveBeenCalled();
  });

  it('bypasses deferral when eager is true (PNG export / presentation mode)', () => {
    const createObserver = vi.fn();
    const onVisible = vi.fn();
    observeTileVisibility({} as Element, onVisible, {
      eager: true,
      createObserver: createObserver as unknown as TileVisibilityObserverFactory,
    });
    expect(onVisible).toHaveBeenCalledTimes(1);
    expect(createObserver).not.toHaveBeenCalled();

    // When IntersectionObserver exists globally, DashboardTile defers unless eager=true.
    vi.stubGlobal(
      'IntersectionObserver',
      class {
        observe() {}
        disconnect() {}
      },
    );
    const deferredMarkup = renderTile(false);
    expect(deferredMarkup).toContain('data-tile-deferred="true"');
    expect(deferredMarkup).toContain('aria-busy="false"');

    const eagerMarkup = renderTile(true);
    expect(eagerMarkup).not.toContain('data-tile-deferred="true"');
  });
});

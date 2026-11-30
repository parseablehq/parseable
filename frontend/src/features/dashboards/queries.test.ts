import { describe, expect, it, vi } from 'vitest';
import { createLimiter, type QueryLimiter } from '../../lib/concurrency';
import type { DashboardTile, DashboardVariable, ParseableClient } from '../../lib/types';
import { DASHBOARD_QUERY_CONCURRENCY, createQueryDeduplicator, loadTile } from './queries';
import type { VariableValues } from './variables';

const bounds = { startTime: '2026-10-10T00:00:00Z', endTime: '2026-10-10T01:00:00Z' };
const signal = new AbortController().signal;
const variables: DashboardVariable[] = [{ name: 'host', label: 'Host', type: 'text' }];
const sql = "SELECT '$ $1 $unknown ${missing} $__interval', '$host' FROM logs";
const promql = 'label_replace(up{host="$host"}, "copy", "$1", "host", "(.*)$") + $__interval';
const tiles: DashboardTile[] = [
  { tile_id: 'sql', tileType: 'code', chartQuery: sql, dbName: ['logs'] },
  { tile_id: 'promql', tileType: 'promql', chartQuery: [promql], dbName: 'metrics' },
];
const mockClient = () =>
  ({
    query: vi.fn().mockResolvedValue([{ events: 12 }]),
    promqlQuery: vi.fn().mockResolvedValue({ resultType: 'vector', result: [] }),
    promqlQueryRange: vi.fn().mockResolvedValue({ resultType: 'matrix', result: [] }),
  }) as unknown as ParseableClient;

it.each(tiles)('sends unknown dollar tokens unchanged in a $tileType tile', async (tile) => {
  const client = mockClient();
  await loadTile(client, tile, variables, { host: 'node-a' }, bounds, createLimiter(4), signal);
  if (tile.tileType === 'code')
    expect(client.query).toHaveBeenCalledWith(
      { sql: sql.replace('$host', 'node-a'), ...bounds },
      expect.any(AbortSignal),
    );
  else
    expect(client.promqlQueryRange).toHaveBeenCalledWith(
      expect.objectContaining({ query: promql.replace('$host', 'node-a'), stream: 'metrics' }),
      expect.any(AbortSignal),
    );
});
it.each(tiles)(
  'still blocks missing values of defined variables in a $tileType tile',
  async (tile) => {
    const client = mockClient();
    for (const values of [{}, { host: [] }] as VariableValues[])
      await expect(
        loadTile(client, tile, variables, values, bounds, createLimiter(4), signal),
      ).rejects.toThrow('Select values for all query variables.');
    expect(client.query).not.toHaveBeenCalled();
    expect(client.promqlQueryRange).not.toHaveBeenCalled();
  },
);

const run: QueryLimiter = (operation) => operation();
const statTile = (sparkline: boolean, type = 'instant'): DashboardTile => ({
  tile_id: 'stat',
  tileType: 'promql',
  chartType: 'query-value',
  chartQuery: ['up', 'process_cpu_seconds_total'],
  promqlQueryType: [type, 'range'],
  promqlStep: '15s',
  dbName: 'metrics',
  config: { layout: { sparkline } },
});

it.each(['instant', 'range', 'both'])(
  'requests range and instant for only query zero with a sparkline, regardless of stored %s mode',
  async (type) => {
    const client = mockClient();
    const result = await loadTile(client, statTile(true, type), [], {}, bounds, run, signal);
    expect(client.promqlQueryRange).toHaveBeenCalledExactlyOnceWith(
      {
        stream: 'metrics',
        query: 'up',
        start: Date.parse(bounds.startTime) / 1000,
        end: Date.parse(bounds.endTime) / 1000,
        step: '15s',
      },
      expect.any(AbortSignal),
    );
    expect(client.promqlQuery).toHaveBeenCalledTimes(2);
    for (const [index, query] of ['up', 'process_cpu_seconds_total'].entries())
      expect(client.promqlQuery).toHaveBeenNthCalledWith(
        index + 1,
        { stream: 'metrics', query, time: Date.parse(bounds.endTime) / 1000 },
        expect.any(AbortSignal),
      );
    expect(result.promql?.[0]).toMatchObject({
      id: 'A',
      range: { resultType: 'matrix', result: [] },
      instant: { resultType: 'vector', result: [] },
    });
    expect(result.promql?.[1]?.range).toBeUndefined();
    expect(result.promql?.[1]?.instant).toEqual({ resultType: 'vector', result: [] });
  },
);

it.each(['instant', 'range', 'both'])(
  'keeps query values instant-only without a sparkline even with stored %s mode',
  async (type) => {
    const client = mockClient();
    await loadTile(client, statTile(false, type), [], {}, bounds, run, signal);
    expect(client.promqlQueryRange).not.toHaveBeenCalled();
    expect(client.promqlQuery).toHaveBeenCalledTimes(2);
  },
);

it.each([
  ['line', 'instant', 0, 1],
  ['line', 'range', 1, 0],
  ['line', 'both', 1, 1],
  ['gauge', 'both', 0, 1],
] as const)(
  'leaves %s requests unchanged in %s mode with sparkline stored',
  async (chartType, type, ranges, instants) => {
    const client = mockClient();
    const tile = { ...statTile(true), chartType, chartQuery: ['up'], promqlQueryType: [type] };
    await loadTile(client, tile, [], {}, bounds, run, signal);
    expect(client.promqlQueryRange).toHaveBeenCalledTimes(ranges);
    expect(client.promqlQuery).toHaveBeenCalledTimes(instants);
  },
);
it.each(tiles)(
  'does not interpret tokens inside a selected value again in a $tileType tile',
  async (tile) => {
    const client = mockClient();
    await loadTile(
      client,
      tile,
      variables,
      { host: '$host $other' },
      bounds,
      createLimiter(4),
      signal,
    );
    if (tile.tileType === 'code')
      expect(client.query).toHaveBeenCalledWith(
        { sql: sql.replace('$host', '$host $other'), ...bounds },
        expect.any(AbortSignal),
      );
    else
      expect(client.promqlQueryRange).toHaveBeenCalledWith(
        expect.objectContaining({ query: promql.replace('$host', '$host $other') }),
        expect.any(AbortSignal),
      );
  },
);

it.each(tiles)('forwards cancellation to all dispatched $tileType requests', async (tile) => {
  const controller = new AbortController();
  const signals: AbortSignal[] = [];
  const pending = vi.fn(
    (_request: unknown, requestSignal: AbortSignal) =>
      new Promise((_resolve, reject) => {
        signals.push(requestSignal);
        requestSignal.addEventListener('abort', () => reject(requestSignal.reason), { once: true });
      }),
  );
  const client = {
    ...mockClient(),
    query: pending,
    promqlQuery: pending,
    promqlQueryRange: pending,
  } as unknown as ParseableClient;
  const operation = loadTile(
    client,
    tile,
    variables,
    { host: 'node-a' },
    bounds,
    createLimiter(4),
    controller.signal,
  );
  const reason = new Error('Selection changed');
  const rejected = expect(operation).rejects.toBe(reason);
  await vi.waitFor(() => expect(signals.length).toBeGreaterThan(0));
  controller.abort(reason);
  await rejected;
  expect(signals.every((signal) => signal.aborted && signal.reason === reason)).toBe(true);
});

describe('dashboard query concurrency limit', () => {
  it('defaults dashboard tile concurrency to 8 and runs 8 distinct tiles in parallel', async () => {
    expect(DASHBOARD_QUERY_CONCURRENCY).toBe(8);
    const limit = createLimiter(DASHBOARD_QUERY_CONCURRENCY);
    let active = 0;
    let peak = 0;
    const resolvers: Array<() => void> = [];
    const client = {
      ...mockClient(),
      query: vi.fn(
        () =>
          new Promise((resolve) => {
            active++;
            peak = Math.max(peak, active);
            resolvers.push(() => {
              active--;
              resolve([{ events: 1 }]);
            });
          }),
      ),
    } as unknown as ParseableClient;
    const batch = Array.from({ length: 16 }, (_, index) =>
      loadTile(
        client,
        {
          tile_id: `tile-${index}`,
          tileType: 'code',
          chartQuery: `SELECT ${index} AS events FROM logs`,
          dbName: ['logs'],
        },
        [],
        {},
        bounds,
        limit,
        signal,
      ),
    );
    await vi.waitFor(() => expect(resolvers).toHaveLength(8));
    expect(peak).toBe(8);
    expect(client.query).toHaveBeenCalledTimes(8);
    // Complete first wave and verify the second wave of 8 starts immediately.
    resolvers.splice(0, 8).forEach((resolve) => resolve());
    await vi.waitFor(() => expect(resolvers).toHaveLength(8));
    expect(peak).toBe(8);
    resolvers.splice(0, 8).forEach((resolve) => resolve());
    await Promise.all(batch);
    expect(client.query).toHaveBeenCalledTimes(16);
  });
});

describe('dashboard query deduplication', () => {
  it('coalesces identical in-flight SQL queries across tiles and uses a single limiter slot', async () => {
    const dedup = createQueryDeduplicator();
    const limit = createLimiter(1);
    let resolveQuery!: (rows: Array<{ events: number }>) => void;
    const client = {
      ...mockClient(),
      query: vi.fn(
        () =>
          new Promise<Array<{ events: number }>>((resolve) => {
            resolveQuery = resolve;
          }),
      ),
    } as unknown as ParseableClient;
    const barTile: DashboardTile = {
      tile_id: 'bar',
      tileType: 'code',
      chartType: 'bar',
      chartQuery: 'SELECT service, COUNT(*) AS events FROM logs GROUP BY service',
      dbName: ['logs'],
    };
    const donutTile: DashboardTile = {
      tile_id: 'donut',
      tileType: 'code',
      chartType: 'donut',
      chartQuery: '  SELECT service, COUNT(*) AS events FROM logs GROUP BY service\n',
      dbName: ['logs'],
    };
    const first = loadTile(client, barTile, [], {}, bounds, limit, signal, { dedup, revision: 0 });
    const second = loadTile(client, donutTile, [], {}, bounds, limit, signal, {
      dedup,
      revision: 0,
    });
    await vi.waitFor(() => expect(client.query).toHaveBeenCalledTimes(1));
    resolveQuery([{ events: 7 }]);
    const [a, b] = await Promise.all([first, second]);
    expect(client.query).toHaveBeenCalledTimes(1);
    expect(a.rows).toEqual([{ events: 7 }]);
    expect(b.rows).toEqual([{ events: 7 }]);

    // A third tile in the same refresh cycle after settlement reuses the result.
    const third = await loadTile(client, donutTile, [], {}, bounds, limit, signal, {
      dedup,
      revision: 0,
    });
    expect(client.query).toHaveBeenCalledTimes(1);
    expect(third.rows).toEqual([{ events: 7 }]);
  });

  it('deduplicates identical PromQL range and instant queries independently', async () => {
    const dedup = createQueryDeduplicator();
    const client = mockClient();
    const lineTile: DashboardTile = {
      tile_id: 'line',
      tileType: 'promql',
      chartType: 'line',
      chartQuery: ['up'],
      promqlQueryType: ['range'],
      promqlStep: '15s',
      dbName: 'metrics',
    };
    const sparkStat: DashboardTile = {
      ...statTile(true, 'instant'),
      tile_id: 'stat-a',
      chartQuery: ['up'],
      promqlQueryType: ['instant'],
    };
    const plainStat: DashboardTile = {
      ...statTile(false, 'instant'),
      tile_id: 'stat-b',
      chartQuery: ['up'],
      promqlQueryType: ['instant'],
    };
    await Promise.all([
      loadTile(client, lineTile, [], {}, bounds, run, signal, { dedup, revision: 0 }),
      loadTile(client, sparkStat, [], {}, bounds, run, signal, { dedup, revision: 0 }),
      loadTile(client, plainStat, [], {}, bounds, run, signal, { dedup, revision: 0 }),
    ]);
    expect(client.promqlQueryRange).toHaveBeenCalledTimes(1);
    expect(client.promqlQuery).toHaveBeenCalledTimes(1);
  });

  it('re-queries fresh data on revision increment, bounds change, or different client', async () => {
    const dedup = createQueryDeduplicator();
    const clientA = mockClient();
    const clientB = mockClient();
    const tile: DashboardTile = {
      tile_id: 'sql',
      tileType: 'code',
      chartQuery: 'SELECT COUNT(*) AS events FROM logs',
      dbName: ['logs'],
    };
    await loadTile(clientA, tile, [], {}, bounds, run, signal, { dedup, revision: 0 });
    await loadTile(clientA, tile, [], {}, bounds, run, signal, { dedup, revision: 0 });
    expect(clientA.query).toHaveBeenCalledTimes(1);

    // Refresh cycle increments revision -> re-queries fresh data.
    await loadTile(clientA, tile, [], {}, bounds, run, signal, { dedup, revision: 1 });
    expect(clientA.query).toHaveBeenCalledTimes(2);

    // Changed bounds -> re-queries fresh data.
    const shifted = { startTime: '2026-10-10T01:00:00Z', endTime: '2026-10-10T02:00:00Z' };
    await loadTile(clientA, tile, [], {}, shifted, run, signal, { dedup, revision: 1 });
    expect(clientA.query).toHaveBeenCalledTimes(3);

    // Different client instance -> isolated cache.
    await loadTile(clientB, tile, [], {}, bounds, run, signal, { dedup, revision: 0 });
    expect(clientB.query).toHaveBeenCalledTimes(1);
  });

  it('keeps the underlying fetch alive when one subscriber aborts and aborts only when all abort', async () => {
    const dedup = createQueryDeduplicator();
    const signals: AbortSignal[] = [];
    let resolveFetch!: (rows: Array<{ events: number }>) => void;
    const query = vi.fn(
      (_request: unknown, requestSignal: AbortSignal) =>
        new Promise<Array<{ events: number }>>((resolve, reject) => {
          signals.push(requestSignal);
          resolveFetch = resolve;
          requestSignal.addEventListener('abort', () => reject(requestSignal.reason), {
            once: true,
          });
        }),
    );
    const client = { ...mockClient(), query } as unknown as ParseableClient;
    const tileA: DashboardTile = {
      tile_id: 'a',
      tileType: 'code',
      chartQuery: 'SELECT COUNT(*) AS events FROM logs',
      dbName: ['logs'],
    };
    const tileB: DashboardTile = { ...tileA, tile_id: 'b' };

    // Case 1: Tile A aborts while Tile B is still waiting -> underlying fetch stays alive.
    const abortA = new AbortController();
    const abortB = new AbortController();
    const reqA = loadTile(client, tileA, [], {}, bounds, run, abortA.signal, {
      dedup,
      revision: 0,
    });
    const reqB = loadTile(client, tileB, [], {}, bounds, run, abortB.signal, {
      dedup,
      revision: 0,
    });
    await vi.waitFor(() => expect(signals).toHaveLength(1));
    const reasonA = new Error('Tile A unmounted');
    const rejectedA = expect(reqA).rejects.toBe(reasonA);
    abortA.abort(reasonA);
    await rejectedA;
    expect(signals[0].aborted).toBe(false);
    resolveFetch([{ events: 99 }]);
    await expect(reqB).resolves.toEqual({ rows: [{ events: 99 }] });
    expect(query).toHaveBeenCalledTimes(1);

    // Case 2: Both subscribers abort -> underlying fetch aborts and entry is evicted.
    const abortC = new AbortController();
    const abortD = new AbortController();
    const reqC = loadTile(client, tileA, [], {}, bounds, run, abortC.signal, {
      dedup,
      revision: 1,
    });
    const reqD = loadTile(client, tileB, [], {}, bounds, run, abortD.signal, {
      dedup,
      revision: 1,
    });
    await vi.waitFor(() => expect(signals).toHaveLength(2));
    const reasonC = new Error('Tile C aborted');
    const reasonD = new Error('Tile D aborted');
    const rejectedC = expect(reqC).rejects.toBe(reasonC);
    const rejectedD = expect(reqD).rejects.toBe(reasonD);
    abortC.abort(reasonC);
    await rejectedC;
    expect(signals[1].aborted).toBe(false);
    abortD.abort(reasonD);
    await rejectedD;
    expect(signals[1].aborted).toBe(true);
    expect(signals[1].reason).toBe(reasonD);

    // A new request for revision 1 runs fresh because the aborted entry was evicted.
    const reqE = loadTile(client, tileA, [], {}, bounds, run, signal, { dedup, revision: 1 });
    await vi.waitFor(() => expect(signals).toHaveLength(3));
    resolveFetch([{ events: 123 }]);
    await expect(reqE).resolves.toEqual({ rows: [{ events: 123 }] });
  });

  it('evicts failed requests so retries execute fresh queries and ignores pre-aborted subscribers', async () => {
    const dedup = createQueryDeduplicator();
    let attempt = 0;
    const query = vi.fn(async () => {
      attempt++;
      if (attempt === 1) throw new Error('Transient 503');
      return [{ events: 42 }];
    });
    const client = { ...mockClient(), query } as unknown as ParseableClient;
    const tile: DashboardTile = {
      tile_id: 'retry',
      tileType: 'code',
      chartQuery: 'SELECT COUNT(*) AS events FROM logs',
      dbName: ['logs'],
    };
    const [r1, r2] = await Promise.allSettled([
      loadTile(client, tile, [], {}, bounds, run, signal, { dedup, revision: 0 }),
      loadTile(client, tile, [], {}, bounds, run, signal, { dedup, revision: 0 }),
    ]);
    expect(r1.status).toBe('rejected');
    expect(r2.status).toBe('rejected');
    expect(query).toHaveBeenCalledTimes(1);

    // Pre-aborted subscriber rejects immediately without triggering a query.
    const preAborted = new AbortController();
    preAborted.abort(new Error('Already cancelled'));
    await expect(
      loadTile(client, tile, [], {}, bounds, run, preAborted.signal, { dedup, revision: 0 }),
    ).rejects.toThrow('Already cancelled');
    expect(query).toHaveBeenCalledTimes(1);

    // Retry after failure executes a fresh request and succeeds.
    const retried = await loadTile(client, tile, [], {}, bounds, run, signal, {
      dedup,
      revision: 0,
    });
    expect(query).toHaveBeenCalledTimes(2);
    expect(retried.rows).toEqual([{ events: 42 }]);
  });

  it('bounds settled results with LRU eviction while preserving active in-flight sharing', async () => {
    const dedup = createQueryDeduplicator({ maxSettled: 2 });
    let resolveInFlight!: (rows: Array<{ events: number }>) => void;
    const query = vi.fn(({ sql }: { sql: string }) => {
      if (sql.includes('inflight')) {
        return new Promise<Array<{ events: number }>>((resolve) => {
          resolveInFlight = resolve;
        });
      }
      return Promise.resolve([{ events: 1 }]);
    });
    const client = { ...mockClient(), query } as unknown as ParseableClient;
    const makeTile = (id: string, sql: string): DashboardTile => ({
      tile_id: id,
      tileType: 'code',
      chartQuery: sql,
      dbName: ['logs'],
    });
    const tileInFlight = makeTile('inf', 'SELECT inflight FROM logs');
    const tile1 = makeTile('t1', 'SELECT 1 FROM logs');
    const tile2 = makeTile('t2', 'SELECT 2 FROM logs');
    const tile3 = makeTile('t3', 'SELECT 3 FROM logs');

    // Start an in-flight query and keep it pending while settling 3 other distinct queries.
    const infA = loadTile(client, tileInFlight, [], {}, bounds, run, signal, {
      dedup,
      revision: 0,
    });
    await loadTile(client, tile1, [], {}, bounds, run, signal, { dedup, revision: 0 });
    await loadTile(client, tile2, [], {}, bounds, run, signal, { dedup, revision: 0 });
    // Touch tile1 so tile2 becomes the least-recently-used settled entry.
    await loadTile(client, tile1, [], {}, bounds, run, signal, { dedup, revision: 0 });
    expect(query).toHaveBeenCalledTimes(3); // inflight + tile1 + tile2

    // Settling tile3 evicts tile2 (LRU), keeping tile1, tile3, and the active in-flight entry.
    await loadTile(client, tile3, [], {}, bounds, run, signal, { dedup, revision: 0 });
    expect(query).toHaveBeenCalledTimes(4);

    // A second subscriber joining the in-flight query still shares it (no extra call).
    const infB = loadTile(client, tileInFlight, [], {}, bounds, run, signal, {
      dedup,
      revision: 0,
    });
    expect(query).toHaveBeenCalledTimes(4);

    // tile1 is still cached; tile2 was evicted and must re-execute.
    await loadTile(client, tile1, [], {}, bounds, run, signal, { dedup, revision: 0 });
    expect(query).toHaveBeenCalledTimes(4);
    await loadTile(client, tile2, [], {}, bounds, run, signal, { dedup, revision: 0 });
    expect(query).toHaveBeenCalledTimes(5);

    resolveInFlight([{ events: 99 }]);
    const [resA, resB] = await Promise.all([infA, infB]);
    expect(resA.rows).toEqual([{ events: 99 }]);
    expect(resB.rows).toEqual([{ events: 99 }]);
  });
});

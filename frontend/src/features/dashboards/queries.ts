import type { QueryLimiter } from '../../lib/concurrency';
import type {
  DashboardTile,
  DashboardVariable,
  ParseableClient,
  QueryRequest,
  LogRecord,
} from '../../lib/types';
import type { QueryResult } from '../../lib/promqlResults';
import { sparklineEnabled } from './queryValue';
import { withQueryTimeout } from './queryTimeout';
import {
  instantCharts,
  promqlQueries,
  sqlQuery,
  text,
  tileDatasets,
  tileStep,
  tileVariableNames,
} from './tiles';
import {
  interpolatePromql,
  interpolateSql,
  resolveDataset,
  type VariableValues,
} from './variables';
// A failed branch must not release the refresh cycle while sibling requests
// are still running (for example, an instant query alongside its sparkline).
async function settled<T extends readonly unknown[]>(
  promises: T,
): Promise<{ [K in keyof T]: Awaited<T[K]> }> {
  const results = await Promise.allSettled(promises);
  const failure = results.find((result) => result.status === 'rejected');
  if (failure?.status === 'rejected') throw failure.reason;
  return results.map((result) => (result as PromiseFulfilledResult<unknown>).value) as {
    [K in keyof T]: Awaited<T[K]>;
  };
}
export const DASHBOARD_QUERY_CONCURRENCY = 8;
export const DEFAULT_MAX_SETTLED_DEDUP_ENTRIES = 64;

type DeduplicatorEntry<T> = {
  controller: AbortController;
  promise: Promise<T>;
  subscribers: number;
  settled: boolean;
};

export type QueryDeduplicator = {
  run: <T>(
    client: object,
    key: string,
    operation: (signal: AbortSignal) => Promise<T>,
    signal: AbortSignal,
  ) => Promise<T>;
};

/**
 * Per-view request deduplicator keyed by client identity and normalized query key.
 * Multiple tiles sharing an identical in-flight or same-cycle query reuse one
 * underlying request, which is only aborted if every active subscriber aborts.
 * Rejections are evicted on settlement so retries always execute fresh requests,
 * and settled results are LRU-bounded so editing SQL or changing variables cannot
 * retain unbounded response payloads.
 */
export function createQueryDeduplicator({
  maxSettled = DEFAULT_MAX_SETTLED_DEDUP_ENTRIES,
}: { maxSettled?: number } = {}): QueryDeduplicator {
  const limit = Math.max(0, maxSettled);
  const caches = new WeakMap<object, Map<string, DeduplicatorEntry<unknown>>>();
  const cacheFor = (client: object) => {
    let cache = caches.get(client);
    if (!cache) {
      cache = new Map();
      caches.set(client, cache);
    }
    return cache;
  };
  const pruneSettled = (cache: Map<string, DeduplicatorEntry<unknown>>) => {
    let settledCount = 0;
    for (const entry of cache.values()) {
      if (entry.settled) settledCount++;
    }
    if (settledCount <= limit) return;
    for (const [entryKey, entry] of cache.entries()) {
      if (!entry.settled) continue;
      cache.delete(entryKey);
      settledCount--;
      if (settledCount <= limit) break;
    }
  };
  return {
    run<T>(
      client: object,
      key: string,
      operation: (signal: AbortSignal) => Promise<T>,
      signal: AbortSignal,
    ): Promise<T> {
      if (signal.aborted) return Promise.reject(signal.reason);
      const cache = cacheFor(client);
      let entry = cache.get(key) as DeduplicatorEntry<T> | undefined;
      if (!entry) {
        const controller = new AbortController();
        const created: DeduplicatorEntry<T> = {
          controller,
          promise: undefined as unknown as Promise<T>,
          subscribers: 0,
          settled: false,
        };
        const raw = (async () => operation(controller.signal))();
        created.promise = raw.then(
          (value) => {
            created.settled = true;
            if (cache.get(key) === created) {
              if (limit === 0) {
                cache.delete(key);
              } else {
                // Move newly settled entry to most-recently-used position before pruning.
                cache.delete(key);
                cache.set(key, created as DeduplicatorEntry<unknown>);
                pruneSettled(cache);
              }
            }
            return value;
          },
          (error) => {
            created.settled = true;
            if (cache.get(key) === created) cache.delete(key);
            throw error;
          },
        );
        // Avoid unhandled rejections when all subscribers abort and drop references.
        created.promise.catch(() => {});
        cache.set(key, created as DeduplicatorEntry<unknown>);
        entry = created;
      }
      const active = entry;
      if (active.settled) {
        // Refresh LRU recency on settled hit.
        cache.delete(key);
        cache.set(key, active as DeduplicatorEntry<unknown>);
        return active.promise.then((value) => {
          signal.throwIfAborted();
          return value;
        });
      }
      active.subscribers++;
      return new Promise<T>((resolve, reject) => {
        let done = false;
        const onAbort = () => {
          if (done) return;
          done = true;
          active.subscribers--;
          if (active.subscribers === 0 && !active.settled) {
            if (cache.get(key) === active) cache.delete(key);
            active.controller.abort(signal.reason);
          }
          reject(signal.reason);
        };
        signal.addEventListener('abort', onAbort, { once: true });
        active.promise.then(
          (value) => {
            if (done) return;
            done = true;
            signal.removeEventListener('abort', onAbort);
            if (signal.aborted) {
              reject(signal.reason);
              return;
            }
            resolve(value);
          },
          (error) => {
            if (done) return;
            done = true;
            signal.removeEventListener('abort', onAbort);
            reject(signal.aborted ? signal.reason : error);
          },
        );
      });
    },
  };
}

export type TileResults = { rows?: LogRecord[]; promql?: QueryResult[] };
export type LoadTileOptions = {
  dedup?: QueryDeduplicator;
  revision?: number;
};
export async function loadTile(
  client: ParseableClient,
  tile: DashboardTile,
  variables: DashboardVariable[],
  values: VariableValues,
  bounds: Omit<QueryRequest, 'sql'>,
  limit: QueryLimiter,
  signal: AbortSignal,
  options?: LoadTileOptions,
): Promise<TileResults> {
  if (
    [...tileVariableNames(tile, variables)].some(
      (name) =>
        !Object.hasOwn(values, name) || (Array.isArray(values[name]) && !values[name].length),
    )
  )
    throw new Error('Select values for all query variables.');
  const revision = options?.revision ?? 0;
  const dedup = options?.dedup;
  const request = <T>(
    endpoint: 'sql' | 'promqlQuery' | 'promqlQueryRange',
    payload: Record<string, unknown>,
    operation: (requestSignal: AbortSignal) => Promise<T>,
  ) => {
    const run = (requestSignal: AbortSignal) =>
      limit(() => withQueryTimeout(operation, requestSignal), requestSignal);
    if (!dedup) return run(signal);
    const key = JSON.stringify({ endpoint, revision, ...payload });
    return dedup.run(client, key, run, signal);
  };
  if (tile.tileType !== 'promql') {
    const sql = interpolateSql(sqlQuery(tile), values, variables);
    if (!sql.trim()) throw new Error('This tile has no SQL query.');
    return {
      rows: await request(
        'sql',
        { sql: sql.trim(), startTime: bounds.startTime, endTime: bounds.endTime },
        (requestSignal) => client.query({ sql, ...bounds }, requestSignal),
      ),
    };
  }
  const stream = resolveDataset(tileDatasets(tile)[0] ?? '', values),
    queries = promqlQueries(tile);
  if (!stream) throw new Error('Select a dataset for this tile.');
  if (!queries.length) throw new Error('This tile has no PromQL query.');
  const start = Date.parse(bounds.startTime) / 1000,
    end = Date.parse(bounds.endTime) / 1000;
  const promql = await settled(
    queries.map(async ({ query: template, type }, index): Promise<QueryResult> => {
      const query = interpolatePromql(template, values);
      const stat = instantCharts.includes(text(tile.chartType));
      const sparkline = index === 0 && sparklineEnabled(tile);
      const step = tileStep(tile, start, end, query);
      const [range, instant] = await settled([
        sparkline || (!stat && type !== 'instant')
          ? request(
              'promqlQueryRange',
              { stream, query: query.trim(), start, end, step },
              (requestSignal) =>
                client.promqlQueryRange({ stream, query, start, end, step }, requestSignal),
            )
          : undefined,
        stat || type !== 'range'
          ? request('promqlQuery', { stream, query: query.trim(), time: end }, (requestSignal) =>
              client.promqlQuery({ stream, query, time: end }, requestSignal),
            )
          : undefined,
      ] as const);
      return { id: String.fromCharCode(65 + index), pending: 0, errors: [], range, instant };
    }),
  );
  return { promql };
}

# Process-wide metadata cache

Dashboards issue many concurrent queries against the same stream. Each query
used to fetch, decompress and parse the stream's `.stream.json` and every
manifest it touched, and every `/api/v1/logstream` call listed the bucket again.
`src/metastore/metadata_cache.rs` keeps those results for a short time and
shares them between queries and requests on one node.

## What is cached

| Entry | Key | Used by |
|---|---|---|
| Decoded `.stream.json` | tenant, stream | query planning (`StandardTableProvider::scan`) |
| All `*.stream.json` bytes | tenant, stream | query planning in Query/Prism mode |
| Decoded manifest (or "missing") | tenant, stream, manifest path | query planning |
| Stream name listing | tenant | `GET /api/v1/logstream` |

Concurrent misses for one key share a single load. Failed loads are not cached.
Each map holds at most 1,024 streams (4,096 manifests); when full, expired
entries are dropped first, then the map is cleared.

## Freshness

* `P_METADATA_CACHE_TTL_MS` (default `2000`) bounds how long an entry is served
  after it was filled. `0` disables the cache entirely; every read goes to the
  metastore as before.
* Every metastore write that changes cached metadata invalidates the stream
  after the write returns: `put_stream_json`, `put_manifest`, `delete_manifest`,
  `put_schema`, `delete_stream_partition` (retention) and `delete_stream`. This
  applies to both the object-store and the Postgres metastore. Writes made on
  this node are therefore visible to the next read without waiting for the TTL;
  writes made by other nodes are visible after at most one TTL.
* A write to a stream missing from the cached listing (stream creation) drops the
  listing; `delete_stream` always drops it.
* Scans that reach into the staging window never read `.stream.json` from the
  cache, so the staging capture/snapshot ordering is unchanged. Such scans read
  from the cache only manifests whose partition ended before the staging window.
  Historical scans read every manifest from the cache.

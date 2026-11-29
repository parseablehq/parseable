# Forwarded requests between nodes

In a distributed deployment some requests are answered by a different node
from the one that received them: Prism forwards dataset statistics, trace
queries and scheduled SQL alert queries to a querier, and queriers forward
stream, role and user changes and OTel generator requests to ingestors. When
`P_CLUSTER_SECRET` is set, the receiving node accepts such a request only with
the cluster secret, and treats it in one of two ways.

## What a forwarded request carries

- **A request made for a user** carries that user's id and tenant
  (`intra-cluster-userid`, `intra-cluster-tenant`). The receiving node runs it
  as that user, with that user's own roles and tenant, and ignores any other
  credential on the request. If the receiving node does not know the user in
  that tenant, it answers `401 Forwarded user is not known to this node`. It
  never runs the request under another credential instead.
- **A request made for no user** (a scheduled SQL alert's query) carries
  `intra-cluster-service: true` and no user id. It runs under the credential
  it brings: the tenant's stored query credential, or for the default tenant
  the querier's own node credential when none is stored.

A request with neither, or with both, is refused.

A node learns about users from the metadata it loads at start and from the
sync that follows a user, role or API-key change. That sync is best effort. A
user whose sync to a node failed is refused on that node (`401`) for forwarded
requests until they sign in again or the node restarts.

## OIDC users in multi-tenant deployments

An OIDC user of a named tenant is stored in that tenant's metadata when they
sign in, but is not synced to other nodes. Until the receiving node has loaded
that metadata, requests forwarded for such a user are refused with `401`:

- dataset statistics on Prism;
- trace list and trace detail on Prism;
- the OTel generator.

Queries the user runs on the node they signed in to are not forwarded and are
not affected. Earlier releases did not refuse these forwarded requests.

## Upgrading

Upgrade **queriers before Prism**.

Requests forwarded for a user are unchanged on the wire, so they work across
versions; a node on this release refuses them for a user it does not know.
Only the scheduled SQL alert query sent by Prism changed: it used to carry the
querier's own username as its user id, and now carries the service marker.

| Prism | Querier | Scheduled SQL alerts evaluated through Prism |
|---|---|---|
| earlier release | this release | Default tenant: work as before. Named tenants: refused (`401`) until Prism is upgraded. |
| this release | earlier release | Refused (`401`) for every tenant until the querier is upgraded. |
| this release | this release | Work. |

Upgrading queriers first limits the gap to scheduled SQL alerts of named
tenants. In no combination does a node on this release run a forwarded request
under a credential broader than the user it was sent for.

SQL alerts evaluated on a standalone or query node, and PromQL alerts, are not
forwarded and are not affected.

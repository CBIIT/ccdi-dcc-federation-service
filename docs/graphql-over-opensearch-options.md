# GraphQL over OpenSearch: investigation and options

Status: proposal; no runtime changes. Reviewed December 7, 2026.

## Scope and interpretation

Limit this investigation to `ccdi-dcc-federation-service`. Keep the existing REST API response contract. Replace direct Memgraph access in migrated request paths with a GraphQL query layer backed by OpenSearch. The sibling `ccdi-dcc-graphql` project is outside scope.

Working interpretation: GraphQL is an internal query interface for the federation REST adapter. A public GraphQL endpoint is optional and requires a separate contract decision. GraphQL responses have a transport-level `data`/`errors` envelope; the REST adapter must preserve the current REST body, headers, status codes, and error behavior.

Memgraph may remain an upstream source for a separate indexing job. If the intention is to eliminate Memgraph entirely, the authoritative ingestion source must be selected separately.

## Current implementation

- `requirements.txt` and `pyproject.toml` declare FastAPI, Pydantic, and the Neo4j driver; neither currently declares a GraphQL server or OpenSearch client.
- `app/services/subject.py` constructs a concrete `SubjectRepository` from an `AsyncSession` and handles Memgraph-specific exceptions. A new route alone will not remove this dependency.
- `app/api/v1/deps.py` supplies database sessions to endpoint dependencies.
- `app/repositories/subject.py` contains derived survival, race/ethnicity, diagnosis, and study-membership rules in addition to query construction.
- `app/api/v1/endpoints/subjects.py` builds the REST response from a subject page and its matching total. Those semantics must survive the backend change.
- `docs/graphql-to-rest-design.md` describes the existing direct-Memgraph design. This proposal supplements it rather than representing an implemented replacement.

## Options

| Option | Integration | Advantages for this project | Main costs / constraints |
| --- | --- | --- | --- |
| Strawberry in Python | GraphQL resolvers use a Python OpenSearch repository; mount `GraphQLRouter` when HTTP access is needed | Fits FastAPI and type-annotated Python; business logic remains in Python; no additional service required | Define GraphQL types explicitly; verify Pydantic/dependency compatibility; refactor existing concrete repository dependencies |
| Ariadne in Python | SDL schema plus Python resolvers, mounted as ASGI or executed in process | Fits an explicitly governed schema-first contract; keeps Python logic and deployment | Maintain SDL and resolver mappings; same repository/indexing work as Strawberry |
| AWS AppSync | REST adapter calls managed GraphQL API; resolvers query OpenSearch directly or through Lambda | Managed GraphQL hosting and AWS integrations | Adds IAM/networking/deployment concerns and a network hop; Python domain logic usually belongs in Lambda; direct OpenSearch integration has documented VPC restrictions |
| Separate Apollo Server | REST adapter calls a Node/TypeScript GraphQL service with custom OpenSearch resolvers | Suitable if a separately owned TypeScript GraphQL platform is already required | Additional runtime/service; translating or remotely invoking Python rules; custom resolvers still required; existing Neo4j-generated resolvers are not reusable as OpenSearch resolvers |

These are GraphQL API implementation options, not automatic Cypher-to-OpenSearch translators. GraphQL defines the contract and resolver orchestration; OpenSearch mappings and Query DSL still implement retrieval.

## Recommendation

Prototype Strawberry and a Python OpenSearch repository inside this project. Choose Ariadne instead if SDL-first schema review is an organizational requirement. Consider AppSync when managed GraphQL operations are a stronger requirement than local Python integration. A separate Apollo service is justified mainly by platform ownership or existing TypeScript infrastructure.

If GraphQL is required as an internal contract, the proposed request path is:

```mermaid
flowchart LR
    C[Existing REST clients] --> R[FastAPI REST adapter]
    R --> G[Typed GraphQL queries and resolvers]
    G --> S[Python search service]
    S --> O[OpenSearch repository and indexes]
    I[Separate indexing job] --> O
    U[Authoritative upstream data] --> I
```

Execute internal operations against the GraphQL schema in process to avoid a self-HTTP call. If GraphQL becomes independently deployed, introduce a typed HTTP client with timeouts and explicit GraphQL-error handling. If the actual requirement is only an optional public GraphQL endpoint, REST and GraphQL can share the Python search service instead; REST need not pass through GraphQL.

The OpenSearch deployment must support required network isolation and credentials. Validate compatibility with the chosen server/library versions before introducing dependencies. GraphQL integration documentation alone does not establish compatibility with this repository's pinned packages.

## Data and resolver design

Use subject, sample, and file indexes with one top-level document per entity and stable unique document IDs. Materialize reusable search facts in the indexing pipeline: normalized sex/race/ethnicity, derived vital status and age, study membership, identifiers, and diagnosis categories. Retain supporting raw data and provenance for response assembly.

Simple independent arrays use multi-valued keyword fields. Related object arrays use nested mappings when predicates must match the same related record. Preserve the distinction between a matching related record and the full related collection returned in the response. Request-dependent study selection cannot always be reduced to one preselected stored study.

Resolvers should expose allowlisted typed filters and bounded pages, not arbitrary client-supplied Query DSL. A list resolver should perform one search for the page and exact total, and return a reusable result object. Child resolvers should read that result rather than issuing separate count/page queries. Batch additional entity lookups to avoid one search per returned item.

Retain complex rules in Python. Compute reusable eligibility facts during indexing; perform response assembly after retrieval. Filtering a fetched page in Python invalidates OpenSearch totals and can underfill pages. Broad requests cannot obtain exact qualifying totals through fixed overfetch alone.

## Subject pilot contract

Illustrative new GraphQL contract (not an existing API):

```graphql
query SubjectPage($filter: SubjectFilterInput!, $page: Int!, $perPage: Int!) {
  subjects(filter: $filter, page: $page, perPage: $perPage) {
    summary { counts { all current } }
    data { id sex vitalStatus }
  }
}
```

For REST `GET /api/v1/subject?sex=F&vital_status=Dead&page=1&per_page=10`, the resolver translates both filters into OpenSearch filters over prepared keyword fields. Use `from: 0`, `size: 10`, `track_total_hits: true`, and stable unique sorting matching the existing contract.

- `all` comes from exact `hits.total.value`, after checking `relation == "eq"` and search completeness.
- `current` is the number of final returned subject records.
- No additional record-eliminating filtering occurs after the page is selected.
- The REST adapter maps GraphQL field names/envelopes into the existing response DTOs and preserves pagination headers.

An exact OpenSearch count is exact for the indexed snapshot, not automatically equal to the latest upstream graph. Validate against a common data snapshot and monitor indexing freshness.

Do not promise arbitrary deep page-number compatibility: ordinary `from`/`size` is limited by the result window, whereas PIT plus `search_after` is cursor-oriented. Decide and benchmark a compatibility strategy before rollout; increasing the result window alone is not a general scaling solution.

## Work needed beyond GraphQL

1. Specify a shared search interface and remove session creation from migrated request dependencies, service constructors, startup readiness checks, and fallback paths. Inventory non-entity endpoints as well as subject/sample/file lists.
2. Implement mappings, projection rules, backfill/rebuild, deletions, and updates to documents affected by related-record changes. Publish versioned indexes only after validation; prevent mixed-generation counts and pages.
3. Add an async OpenSearch client lifecycle, credentials, timeouts, retries, and completeness checks. Avoid silently reporting backend failures as valid empty cohorts.
4. Add GraphQL schema, typed resolvers, validation, query depth/complexity limits, batching, and transport-appropriate errors. Existing REST rate limiting does not automatically constrain GraphQL operation cost.
5. Preserve field allowlists, harmonized/unharmonized values, missing-value semantics, count buckets, identifiers, and request-dependent response metadata.
6. Verify that the runtime can start and serve migrated endpoints while Memgraph is unavailable. Merely removing a repository call is insufficient if startup or shared dependencies still require it.

## Investigation and rollout gates

Begin with a time-boxed 3–5 engineer-day subject feasibility spike, assuming a representative dataset and accessible development OpenSearch instance. This is a planning allowance, not a measured delivery estimate.

Deliver a minimal schema/resolver, subject projection, one REST-to-GraphQL path, and parity measurements for sex/vital-status filtering and summaries. Include zero matches, partial last pages, duplicate upstream relationships, missing survival data, and rejected backend responses. Demonstrate no Memgraph connection in the serving process. Measure latency, OpenSearch request count, projection size, and rebuild time.

At the checkpoint decide:

- Internal GraphQL contract versus an additional public endpoint.
- Strawberry versus SDL-first Ariadne, or a managed AppSync deployment.
- Batch freshness target versus incremental updates.
- Deep-pagination compatibility and the schema for entity relationships.
- Scope of complete runtime Memgraph removal, including organization, namespace, metadata, and health endpoints.

Then re-estimate full migration. The earlier 10–13 engineer-week estimate covered OpenSearch migration before this GraphQL requirement; it is not a validated estimate for the expanded architecture. Adding GraphQL does not eliminate indexing, domain-rule migration, or parity testing.

## Primary references

- [FastAPI GraphQL integration](https://fastapi.tiangolo.com/how-to/graphql/)
- [Strawberry FastAPI integration](https://beta.strawberry.rocks/docs/integrations/fastapi)
- [Ariadne FastAPI integration](https://ariadnegraphql.org/server/next/Integrations/fastapi-integration)
- [AppSync OpenSearch integration and networking restriction](https://docs.aws.amazon.com/appsync/latest/devguide/tutorial-elasticsearch-resolvers.html)
- [AppSync direct data sources versus Lambda](https://docs.aws.amazon.com/en_en/appsync/latest/devguide/choosing-data-source.html)
- [Apollo custom data fetching](https://www.apollographql.com/docs/apollo-server/data/fetching-data)
- [OpenSearch search API](https://docs.opensearch.org/latest/api-reference/search-apis/search/)
- [OpenSearch pagination](https://docs.opensearch.org/latest/search-plugins/searching-data/paginate/)
- [OpenSearch nested fields](https://docs.opensearch.org/latest/field-types/nested/)

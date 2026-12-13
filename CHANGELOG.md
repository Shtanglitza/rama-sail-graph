# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

> **Note:** This project is not published to Maven Central or Clojars and has no git
> tags yet. Consume it via a `:git/sha`-pinned [git dependency](README.md#installation).
> The headings below are development milestones, not tagged releases.

## Unreleased

### Security
- **SPARQL UPDATE endpoint is now read-only by default.** Previously the HTTP endpoint
  accepted unauthenticated SPARQL UPDATE with `Access-Control-Allow-Origin: *`; since a
  form-encoded POST is a CORS "simple request", any web page could fire
  `DELETE WHERE { ?s ?p ?o }` at a reachable server. Updates now require `--allow-updates`,
  an optional `--auth-token` (Bearer) gate, and a configurable `--cors-origin`.
- **Breaking: the SPARQL server listens on 127.0.0.1 by default.** It listened on every interface.
  `--bind <addr>` sets the address (`--bind 0.0.0.0` for the old behaviour); `--host` is still the
  Rama conductor. The Docker image passes `--bind 0.0.0.0` inside the container (`SPARQL_BIND`) and
  docker-compose publishes the port on the host's 127.0.0.1, as before.
- **The SPARQL server caps request bodies and concurrent requests.** A `/sparql` body over
  `--max-body` (default 10 MB) is `413`; more than `--max-concurrent` (default 32) `/sparql` and
  Graph Store requests at once wait up to 1 s, then get `503` with `Retry-After: 1`. `/health` and
  `/metrics` are never limited; `0` turns either limit off.
- **The Bearer token is compared in constant time** (SHA-256 digests, `MessageDigest/isEqual`), so
  response timing reveals nothing about a guessed token.

### Added
- **`:fallback :error`**, an option of `create-rama-sail`: a query that cannot run as a Rama plan throws
  instead of falling back to RDF4J's evaluation, so tests and benchmarks notice it. The default,
  `:rdf4j`, is unchanged.
- **Docker: two workers on one host.** `docker-compose.two-workers.yml` adds a second supervisor and
  deploys the module on two worker processes (`RAMA_WORKERS`, new in the entrypoint, default 1; the
  deploy waits for that many supervisors). `docker/ryow-stress.py` writes through SPARQL UPDATE and
  the Graph Store protocol and reads every write back at once; with it the commit barrier was
  checked across the two workers (848 writes, 2,416 reads checked, none stale, every write
  `X-Rama-Visible: true`). One host only, not a multi-machine cluster.
- **JSON-LD.** CONSTRUCT/DESCRIBE results and Graph Store GET answer `application/ld+json` when the
  `Accept` header asks for it (Turtle stays the default), Graph Store PUT/POST take JSON-LD bodies,
  and `bulk/load-file!` reads `.jsonld` files (new dependency `rdf4j-rio-jsonld`). A JSON-LD body
  counts against `--max-body`, since the parser reads it whole; one that puts triples in a named
  graph of its own is a `400`, since the request names the graph. Remote `@context` URLs load only
  from RDF4J's list of well-known contexts. JSON-LD lowercases language tags, and a triple term is
  `406` as JSON-LD (JSON-LD has no syntax for one).
- **Writes report whether they are visible yet: `X-Rama-Visible`.** A SPARQL UPDATE with
  `--sync-commits` and every Graph Store write answer `X-Rama-Visible: true` once queries can see
  the change. When that wait times out the write still succeeds (it is stored and will apply), with
  `X-Rama-Visible: false`; a Graph Store write whose wait timed out used to be a `500`. CORS exposes
  the header to browser clients. Applications that embed the SAIL read the same flag with
  `rama-sail.sail.adapter/commit-visible?` (or the `CommitVisibility` interface of the SAIL
  connection).
- **SPARQL UPDATE can wait until its change is visible, on a real cluster too.** `--sync-commits`
  on the server makes an update return only once a query sent after it sees the change. It is on by
  default in Docker (`SPARQL_SYNC_COMMITS=false` turns it off, e.g. for bulk loads) and off by
  default elsewhere. The SAIL's `:sync-commits` used Rama's test API, so it
  worked only on an in-process cluster; it now has an `:applied` mode, picked by `true` on a real
  cluster, that compares the depot partitions' end offsets with the indexers' processed offsets
  (`rama/microbatch-depot-info`) and then waits until no commit or graph clear is queued. Namespace
  changes are covered the same way. The commit is durable before the wait, so a wait that times out
  (`:sync-timeout-ms`, default the query timeout) logs a warning instead of failing the commit.
- **Docker quickstart**: a `Dockerfile` that builds the module and the SPARQL server from
  source, and a `docker-compose.yml` for a single-node Rama cluster (ZooKeeper, conductor, one
  supervisor, module deploy, SPARQL endpoint). The same image also runs the endpoint on an
  in-process cluster in one container. Rama is downloaded from Red Planet Labs at build time and
  checked against its SHA-256; no image is published, since Rama's licence does not allow
  redistributing it. Writes are off unless `SPARQL_AUTH_TOKEN` (or `SPARQL_ALLOW_UPDATES=true`)
  is set.
- **SPARQL 1.1 Graph Store HTTP Protocol** at `/data` (and `/rdf-graphs/service`): GET, HEAD, PUT,
  POST and DELETE of a graph named by `?graph=<IRI>` or `?default`. Uploads (Turtle, N-Triples,
  RDF/XML) stream through `rama-sail.bulk`; PUT parses the body before clearing the graph, so a
  malformed body changes nothing. Writes are gated like SPARQL UPDATE and return once the indexer has
  applied them. `build-app` takes new `:cluster` and `:module-name` options for the writes (without
  them, writes are `501`); the CLI passes them. CORS now allows `HEAD`, `PUT` and `DELETE`.
- **W3C RDF 1.2 and SPARQL 1.2 test suites** (`lein test :w3c`), vendored from w3c/rdf-tests
  (`test/resources/w3c/SOURCE.md`): every SPARQL 1.2 suite (triple terms, codepoint escapes,
  expressions, grouping, language direction, version, syntax) and the Turtle, TriG, N-Triples,
  N-Quads and RDF/XML 1.2 suites, each test run through the store. Expected failures are listed by
  test id with their reason, and the run fails when one of them passes.
- The SPARQL 1.1 property-path suite runs on the same W3C runner: its named-graph tests (`pp07`,
  `pp34`) now load their graphs and pass. Queries are parsed with their file as base IRI, as the
  W3C suites expect.
- N-Quads loading (`rdf4j-rio-nquads`): the bulk loader and SAIL `add` read `.nq` files, which
  failed before for want of the parser.
- **`rama-sail.migrate`: rewrite subject-position triple terms before the RDF4J 6 upgrade.** RDF 1.2
  allows a triple term only as an object. `migrate!` moves every `<< s p o >> :x :y g` to a reifier
  (`R rdf:reifies << s p o >> g`, `R :x :y g`; one deterministic blank node per distinct triple
  term, nested subject-position terms innermost first) through `:commit` records, waits until the
  indexer has applied it and checks that nothing is left; `dry-run` reports what it would change.
  Reads through a new read-only `triple-term-quads` query topology (paged key ranges of `$$spoc` and
  `$$ospc`). Run it on this RDF4J 5 version, after a module update and with other writers stopped,
  in the same maintenance window as the RDF4J 6 upgrade: the RDF4J 5 server no longer answers
  `<< s p o >> :x ?y` on migrated data. The README lists the steps.
- **Queries that grew with the data now stay flat (1M triples).** A profile showed where the seven
  slow BSBM queries read too much:
  - Limited index scans: a new `find-triples-limit` query topology reads the index in key order and
    stops after about as many quads as it needs. `find-bgp` uses it for a BGP with a result limit
    (not under `GRAPH ?g`), and self-join LIMIT attempts read only that many triples. The driver of
    a LIMIT over lookups no longer reads the whole predicate.
  - Filtered property lookups: a join of a few rows with `?s p ?o FILTER(...)` becomes a batched
    lookup followed by the filter, instead of a filtered scan of the whole property (Q1, Q4, Q10).
  - Lookups by object: `batch-enrich` can key on the object (`:by-object?`, new
    `batch-lookup-by-object` query topology on `$$posc`), so `?y p ?x` with `?x` bound by a few
    rows no longer scans the predicate (Q5). LIMIT attempts still chain only lookups by subject,
    which cannot multiply rows.

  BSBM on 1,005,547 triples (local single-node cluster, runs alternated between main and this
  change on the same store), p50 before -> after: Q1 181 -> 7.5 ms, Q4 317 -> 8.1, Q5 421 -> 18.7,
  Q10 535 -> 5.8, QJ1 441 -> 20.6, QJ3 571 -> 20.9, QJ4 127 -> 6.2; the other six unchanged; query
  mix 2.6-2.9 s -> 0.16-0.20 s.
- **Bulk loading, about 18x faster on 1M triples.** A profile of the indexer showed it spends a load
  committing microbatches to disk, not indexing: its worker threads were 40% idle and 44% in RocksDB
  batch writes, fsync and log writes, with about 16% in the indexing dataflow. Three changes follow:
  - Module launch options (`core/indexer-launch-options`): 5,000 records per depot partition per
    microbatch and a PState flush batch of 100,000 paths. They apply when a module is first
    launched; on an existing deployment set the two Rama dynamic options by hand (README, Bulk
    Loading).
  - `rama-sail.bulk`: `load-file!` (N-Triples, Turtle, TriG, RDF/XML, streamed) and `load-quads!`
    append `:commit` records with backpressure, and return when the data is queryable.
    `await-applied!` waits on a marker appended to the commit log, so it also covers records the
    indexer has not read yet.
  - `[:config {option value}]` depot records (`core/set-indexer-option!`) change
    `commit-ops-per-microbatch` and `clear-quads-per-microbatch` at runtime. The default commit
    budget is now 10,000 (was 4,000).

  Loading 1,005,547 BSBM triples on a local single-node cluster: 1,899 s before (530/s), 825 s with
  per-triple appends and the launch options, 107 s with the bulk loader (9,378/s).
- 1M-triple scale benchmark in the README: the query mix grows from 225 ms at 59K triples to about
  2.4 s; point lookups stay flat, filtered scans and `LIMIT`-over-join queries grow 10-19x.
- Bench: `cluster-bench :bulk true :bulk-budget N`; the loader's indexing deadline scales with the
  load size (it was a fixed 2 minutes).
- **CI runs every test namespace.** Eight namespaces were never run in CI, among them the
  SPARQL server's UPDATE security tests, the RDF4J SAIL compliance tests and the property-path
  caps. The test lists now live in `project.clj` (`lein test :unit`, `:integration`, `:w3c`),
  the release workflow runs the same gate as CI instead of two unit namespaces, and
  `ci-gate-test` fails when a new test namespace is in none of them. `find-bgp-test` runs
  against the real module again.
- SPARQL server flags: `--allow-updates`, `--auth-token`, `--cors-origin`; startup warns on
  the risky writable + wildcard-CORS + no-token combination.
- Property-path evaluation cap (`*path-materialization-limit*`): unbounded `?x :p* ?y` over a
  large store now fails fast with a clear error instead of OOM-ing the worker.
- Library infrastructure: CI workflows (unit + integration + W3C conformance), API stability
  boundaries, this changelog, and community/validation docs.
- Generative N-Triples serialization round-trip suite and metamorphic optimizer-equivalence suite.
- Differential test suite against RDF4J's MemoryStore (`memorystore-parity-test`, runs in CI).
- Randomized query suite (`random-query-parity-test`, runs in CI): seeded random SPARQL over
  OPTIONAL/UNION/FILTER/BIND/VALUES/subqueries/GRAPH; checks that unoptimized, optimized and
  statistics-optimized plans agree, and matches RDF4J where RDF4J follows the spec. Failures
  are shrunk to a minimal query. `RANDOM_QUERY_SEED` / `RANDOM_QUERY_COUNT` override the run.

### Changed
- **`FILTER EXISTS`, `FILTER NOT EXISTS` and `MINUS` run in Rama** instead of falling back to RDF4J's
  evaluation, which made one store round trip per row
  ([#53](https://github.com/Shtanglitza/rama-sail-graph/issues/53)). They compile to a semi-join or
  anti-join (new `semi-join` query topology, no new PState) that reads the inner pattern once, or only
  for the keys of the left rows when there are few of them. **Update the module** to get
  this: with one that lacks the topology, the SAIL logs a warning and evaluates these queries with
  RDF4J as before. Some shapes still fall back, among them those where RDF4J departs from the SPARQL
  spec, so that answers stay RDF4J's; the README lists them. An `EXISTS` with a single outer row
  costs up to about 0.7 ms more than before.
- **Breaking: the indexer keeps 13 PStates instead of 18; redeploy from empty storage.** Every
  microbatch pays a fixed cost per PState per task (mostly a disk sync) and RocksDB reserves disk per
  PState, so fewer PStates make every write path cheaper: one write took 27% less time to become
  visible on the in-process cluster on a laptop SSD (median 3.0 s against 4.2 s, 40 writes per run,
  runs in ABBA order). `$$type-subjects` and `$$subject-types`
  are gone: they held exactly the keys of `$$type-subject-count` and `$$subject-type-count`, which the
  type-view queries now read. `$$pred-subj-count` and `$$pred-obj-count` are gone: a predicate's
  distinct subject and object counts change when `$$spoc` gains or loses a subject -> predicate
  entry and `$$posc` a predicate -> object entry, decided in the same event as the index write.
  `$$commit-clock` is now `:commit-clock` in `$$indexer-config`. (From Nov 29 to Dec 2, 2026 main
  instead kept the two counters inside `$$predicate-stats` rows, which ran the 4 GB worker out of
  heap on a 1M-triple bulk load at `:commit-ops-per-microbatch 60000`; a module deployed from main
  in that window also needs empty storage.)
  Query results and statistics are unchanged. Rama cannot move data between PStates, so a module
  running earlier code cannot be updated in place: destroy it, launch this version and reload the
  data (Docker: `docker compose down -v`, then `up`; `docker compose run --rm deploy update` says
  so instead of failing with Rama's error).
- CI runs the integration tests as two parallel jobs, the module and query layer and the SAIL and
  server layer (`lein test :integration-module` / `:integration-sail`; `:integration` still runs
  both). The namespaces are listed once, in `integration-namespaces` in `project.clj`, and
  `ci-gate-test` checks that the halves don't overlap. `aggregate-test` shares one in-process
  cluster instead of starting one per test.
- **Breaking: RDF4J 6.1.0 (from 5.2.2), RDF 1.2 and SPARQL 1.2; Java 25.** RDF4J 6 replaces RDF-star
  with RDF 1.2: a triple term (`<<( s p o )>>`, RDF4J `TripleTerm`) is a value allowed only as an
  object, and SPARQL `<< s p o >> :source ?x` reads the triple's reifiers
  (`?r rdf:reifies <<( s p o )>> ; :source ?x`). `~ ?r` (the reifier) and `{| ... |}` (annotations)
  work in queries and data. **A store with triple terms in subject position must be migrated with
  `rama-sail.migrate` on the previous (RDF4J 5) release before upgrading** (README, "Before upgrading
  to RDF4J 6"); reading such data now fails with an error naming `rama-sail.migrate`. Stored
  canonical strings are unchanged (checked against strings recorded on RDF4J 5.2.2), so migrated
  data is found as before. Clients and the SPARQL server need Java 25 (RDF4J 6 is compiled for it;
  CI and releases build on 25). The module no longer loads RDF4J classes (`DEFAULT-CONTEXT-VAL`
  moved to the new `rama-sail.terms`), so Rama workers stay on the Java they run. Related changes:
  - Language-tagged literals with a base direction (`"text"@ar--rtl`) are stored as
    `"text"@ar--rtl`.
  - The bulk loader keeps language tags as written; RDF4J 6's parsers lowercase them by default,
    which would no longer match data stored earlier and SPARQL constants.
  - `TRIPLE(s, p, o)` is an error unless `s` is an IRI or blank node and `p` an IRI (a triple term
    as subject was allowed before). Module-side change: redeploy the module.
  - `isTRIPLE`, `SUBJECT`, `PREDICATE` and `OBJECT` (RDF4J 6's `IsTriple` / `TripleComponent`)
    compile to native plans.
  - `<< s :p ?o >> :source :hr` starts from the selective pattern: a `batch-enrich` may now carry
    the triple-term checks and the binding of its parts above it, so `rdf:reifies` is looked up
    per reifier instead of scanned.
  - SPARQL 1.2 expression semantics, all module-side (redeploy the module): `LANG` of
    `"x"@en--ltr` is `"en"` and `DATATYPE` is `rdf:dirLangString`, and the direction takes part in
    `=`; `=` compares triple terms part by part (`<<( :a :b 123 )>> = <<( :a :b 123.0 )>>`) and
    `ORDER BY` orders them by subject, then predicate, then object; the effective boolean value of
    an invalid `xsd:boolean` (`"z"^^xsd:boolean`) is a type error instead of false.
  - A constant triple term used outside its pattern (`CONSTRUCT WHERE { << :a :b :c >> :q :z }`)
    is bound again after the pattern is rewritten, so the CONSTRUCT template sees it.
  - RDF4J's SAIL test suite 6.1.0 runs on JUnit 6.1.1 (the 1.10 console launcher could not
    discover its tests): RDFStoreTest passes 41 of 41, SailIsolationLevelTest 10 of 10.
  - Queries that fall back to RDF4J's evaluation run on a copy of the query tree. RDF4J 6 builds
    some nodes (`STRLANGDIR`, ...) on immutable lists, which the evaluation rewrote in place.
- **Rama 1.10.0 (from 1.9.0), Clojure 1.12.6.** Rama 1.10 fixes yielding selects over two range
  navigators, which the limited index scans (`find-triples-limit`) use, and stalled or failed
  backups. It also bundles Ring 1.15 on Jetty 12 and Jackson 2.22, which collided with versions this
  project pinned or pulled in through RDF4J: Ring is now 1.15.5 with Rama's own Jetty server, and
  RDF4J's older `jackson-core` and `commons-io` no longer shadow Rama's (the old `jackson-core`
  broke AOT compilation). Rama 1.10.0 is now the minimum: deploy the module only to 1.10 clusters,
  and run `lein clean` after pulling this change.
- README reference results re-measured at 6K, 59K and 1M triples after the limited scans and
  lookups: query mix 96 ms, 106 ms and 153 ms (previously 225 ms at 59K and 2.4 s at 1M). The
  earlier before/after comparison at 1M is kept as a separate subsection.
- README Known Limitations: `ORDER BY ... LIMIT` and `DISTINCT ... LIMIT` over a large
  intermediate result still compute every row.
- **RamaSail advertises the isolation levels it provides.** It inherited RDF4J's `AbstractSail`
  defaults, under which every transaction nominally ran as `SERIALIZABLE`; RDF4J's
  `SailIsolationLevelTest`, now part of the compliance tests, fails that level against this store.
  Supported levels are now `NONE`, `READ_UNCOMMITTED` and `READ_COMMITTED` (default). Behavior
  change: `begin()` with `SNAPSHOT_READ`, `SNAPSHOT` or `SERIALIZABLE` throws instead of silently
  running with weaker guarantees. Transactions started without a level are unaffected.
- **A SAIL commit is one depot record.** `commit()` appended one record per operation, one network
  round trip each, and a failure partway left half a commit in the store. It now appends the whole
  commit as a single `[:commit [op ...]]` record (several for commits over 5,000 operations,
  `:commit-chunk-size`), so a commit of up to that size is accepted all-or-nothing. The indexer
  stores it in a new `$$commit-queue` PState and applies a bounded number of operations per microbatch
  (`commit-ops-per-microbatch`), oldest commit first: every commit record goes to one depot
  partition, so commits take effect in the order they were appended. On a local cluster a
  20,000-statement commit went from 597 s to return (599 s until visible) to 0.24 s to return (21 s
  until visible). Direct per-quad depot appends are unchanged (59K load 69.1 s vs 70.6 s).
  Readers can see part of a large commit while it is applied; the new `pending-commit-count` query
  topology returns 0 when every commit is fully applied, and `:sync-commits` waits for it.
  **Deploy order is free:** the SAIL sends commit records only when the module has that query
  topology and otherwise appends one record per operation as before. Tests that waited for "N
  records processed" after an N-statement commit must use depot offsets instead
  (`test-helpers/wait-indexed!`).
- **`LIMIT` over property lookups stops reading early.** The planner adds cheaper attempts that
  truncate the driving pattern, and the executor falls back to the full plan when an attempt yields
  too few rows, so results stay exact. On BSBM with 59K triples the median query mix time fell from
  496 ms to 237 ms; QJ1 went from 103 ms to 29 ms, QJ3 from 162 ms to 36 ms and QJ4 from 47 ms to
  9 ms. An older module ignores the attempts and still returns correct results.
- **Property lookups scale with the input instead of the store.** `batch-enrich` now applies to
  either side of a join when the input is no larger than the property, and to `OPTIONAL` property
  patterns with no filter. On BSBM with 59K triples the median query mix time fell from 1,055 ms
  to 488 ms; Q7 went from 178 ms to 2.6 ms and Q8 from 115 ms to 2.0 ms. **Deploy the module before
  the clients:** an older module ignores the plan's `:optional?` flag and drops unmatched rows.
- Upgraded Rama 1.6.0 → 1.9.0 (1.9.0 fixes a yielding `local-select>` in a microbatch topology reading a closed RocksDB instance; the indexer yields on large scans). (Run `lein clean` after changing the Rama dependency to clear
  stale AOT bytecode.)
- **Expression engine rebuilt** with a typed numeric tower (Long/BigInteger/BigDecimal/Double)
  and SPARQL three-valued logic / type-error semantics. Behavior changes: plain/untyped literals
  no longer compare numerically (`"10" < "9"` is `true` as strings); MIN/MAX over untyped values
  order lexically; arithmetic is datatype-typed (`1+1` → `"2"^^xsd:integer`, integer/integer →
  decimal); EBV of unbound/IRI is a type error.
- Aggregates: exact SUM/AVG (no double coercion), datatype-aware MIN/MAX, correct `COUNT(DISTINCT *)`.
- Indexer: cooperative yielding (`{:allow-yield? true}`) on large subindexed scans; stat updates
  use no-read `termval` writes.

- **One term comparator for `=` / `!=` / `IN`, `<` / `<=` / `>` / `>=`, ORDER BY and MIN/MAX**
  (checked cell by cell against Apache Jena). Behavior changes:
  - Ordering two IRIs (or blank nodes, or literals of an unknown datatype) is now a type
    error, as in strict SPARQL and RDF4J. `FILTER(?a < ?b)` over IRIs returns no rows; write
    `FILTER(STR(?a) < STR(?b))` (the self-join optimization accepts both). ORDER BY still
    sorts IRIs.
  - Literals of different value classes are unequal instead of a type error
    (`"4"^^xsd:integer = "a"@en` is false, `!=` true), as in Jena; a literal whose value is
    unknown (unknown datatype, ill-typed) compared with a different term is still an error.
    `NaN = NaN` is false.
  - Date/time literals (dateTime, date, time, gYear, ...) compare as XSD values with
    timezones (`<` is a type error when indeterminate) instead of as strings.
  - Literals that `<` cannot compare sort as in RDF4J: numbers, then date/time, then by
    datatype IRI (so language-tagged strings come before plain strings).
  - `REGEX` requires a string or language-tagged text and a plain string pattern (numbers,
    IRIs and custom datatypes are a type error), as in SPARQL, RDF4J and Jena.

### Fixed
- **Pre-bound variables (`setBinding`) are part of the result again.** A query prepared with
  `setBinding("s", ...)` that ran as a Rama plan returned rows without `?s`, and `BIND`, `ORDER BY`
  and aggregates over `?s` saw it unbound. The variable now has its value there, as in RDF4J's
  MemoryStore. A `VALUES` table in the query that also sets the variable keeps its own values, as in
  RDF4J.
- **A `FILTER` before an `OPTIONAL` now sees the group's `VALUES`, as in RDF4J.** For
  `{ FILTER(isIRI(?a)) OPTIONAL { ... } VALUES ?a { ... } }`, RDF4J's parser places the filter below
  the join with `VALUES`, and RDF4J evaluates the `VALUES` table first, so the filter sees `?a`. The
  Rama path evaluated the filter where it was parsed, with `?a` unbound, and returned no rows, while
  the same query in a transaction with pending changes (RDF4J's evaluation) returned them. Both paths
  now return the `VALUES` rows that pass. Other filters written before an `OPTIONAL` keep RDF4J's
  scope (README, "RDF4J SAIL Compliance").
- **A triple stored in several graphs now matches once per graph on every query path.** Outside
  `GRAPH`, a pattern returned such a triple once when the query ran in the Rama module and once per
  graph when RDF4J evaluated it (fallback operators such as `MINUS`, or a transaction with pending
  changes), so the same query's rows and `COUNT(*)` depended on the path it took. Both now return
  one row per graph, as RDF4J's own stores do; the SPARQL spec's set semantics is one `DISTINCT`
  away (README, "RDF4J SAIL Compliance"). This changes results for data with such triples. Also,
  `LIMIT` over a single pattern without `GRAPH` now stops reading early, which was unsafe while
  copies were merged.
- **Deleting the last triple no longer leaves empty counter maps behind.** The indexer's occurrence
  counters (per predicate and subject, per predicate and object, per type and subject, per subject
  and type) removed a counter that reached 0 but kept its now-empty parent map, so every predicate,
  type or typed subject that lost all its triples left an entry behind for good. Those maps are
  pruned now. A counter is also never stored as 0 any more, and an add treats a stored 0 like a
  missing counter, so a 0 left by earlier data can no longer stop a re-added triple from counting
  as a distinct subject or object, or from reappearing in the type views. Module-side change:
  redeploy the module.
- **Dropped depot records and unhandled plan operators now reach the worker log.** The module logged
  them as warnings, but Rama's `log4j2.properties` shows only errors from loggers outside Rama's own
  (`rootLogger.level=error`), so on a cluster they were never logged: a malformed record (for
  example from a direct depot or REST append) was dropped without a trace. Both are logged as errors
  now; a dropped record is lost data and an unhandled operator returns empty results.
  `rama-sail.module.queries/warn-unhandled-op` is renamed `log-unhandled-op`.
- **Concurrent `bulk/await-applied!` callers no longer slow each other down.** Each wait appended a
  sync token to the one `:sync-token` setting, so concurrent waiters overwrote each other's token and
  each sat out a 5 s round before trying again: 16 concurrent 10-triple Graph Store POSTs took 82-100 s
  on the in-process cluster. Waiters in one process now share the sync rounds (16 concurrent POSTs:
  8.6 s, against 6.2 s for one). A round also waits up to 60 s for a slow microbatch instead of
  giving up after 5 s; it still gives up after 5 s once a writer in another process has replaced its
  token.
- **`deps.edn` matches `project.clj` again.** It still pinned RDF4J 5.2.2 and Ring 1.10.0, lacked
  `rdf4j-rio-nquads`, the `jetty-server` exclusion and the `commons-io` pin, so a `deps.edn`
  (git dependency) consumer could not load the library (`Literal$BaseDirection` is RDF4J 6).
- **`rama-sail.server.connection/stop!` closes the RepositoryConnection.** It cast the connection
  to `java.io.Closeable`, which a RepositoryConnection is not (only `AutoCloseable`); the cast
  failed inside an empty `catch`, so the connection stayed open.
- **Rama query errors reach the error mapping unwrapped.** Queries run in a `future`, whose `deref`
  wraps the query's exception in `ExecutionException`; `errors/wrap-rama-exception` therefore never
  recognised QueryTopologyInvokeFailed, TopologyDoesNotExist or network errors, and
  `getStatements` / `hasStatement` could throw the wrapper. The cause is now rethrown.
- **Filter selectivity for `sameTerm`, the type checks and `isTRIPLE`.** The cost model keyed these
  on an expression type nothing produces, so they were all estimated at the 0.3 default; `sameTerm`
  is now 0.05 and the type checks 0.8, as documented. Join orders can change for queries using them.
- **Aggregates and comparisons that disagreed with SPARQL 1.2 / XPath.** Checked against RDF4J's
  MemoryStore, and against the spec where RDF4J deviates:
  - `AVG` of no values returns `"0"^^xsd:integer` (was unbound).
  - `SUM` / `AVG` of `xsd:double` values return `xsd:double` (a whole sum was `xsd:integer`, an
    average `xsd:decimal`).
  - A bound non-numeric value makes `SUM` / `AVG` an error, so the variable stays unbound (it was
    skipped: `1` and `"a"` summed to 1). Unbound values are still skipped.
  - `-0.0 = 0.0` and `-0.0 = 0` are true, and the effective boolean value of `-0.0` is false.
  - `REGEX` flags follow XPath `fn:matches`: `q` matches the pattern literally, `i` folds case over
    Unicode (`"ÉCOLE"` matches `"école"`), and any flag other than `s m i x q` is an error (was
    ignored).
  - `SUBJECT()` / `PREDICATE()` / `OBJECT()` and triple-term `=` read a nested triple term whose
    literal contains `>>` or `<<` correctly (the term ended at the first `>>`).
  - A GROUP BY key that is unbound leaves its variable unbound inside the module, instead of
    binding it to nil (the SAIL already hid the nil).
  Module-side change (aggregation runs in the module): redeploy the module.
- The benchmark regression test (`rama-sail.bench.regression-test`, not in CI) ran its latency
  checks on an empty store: it appended three-term `[:add [s p o]]` records, which the indexer has
  rejected since quad records were validated. It now loads its data through the SAIL on one shared
  in-process cluster and checks each query's row count.
- **A sequence inside `*` or `+` could return wrong results.** For
  `:a (:p1/:p2/:p3)* ?x` the compiler ordered the step's patterns by estimated cardinality, and the
  module reads a step's start from its first pattern and its end from its last. A reordered step
  walked from `:p3`'s subject to `:p1`'s object. This did not need skewed statistics: on a chain
  with equal counts for the three predicates the query returned only its start node (1 row instead
  of 101), and on the W3C `pp02` data `[:a :b]` instead of `[:a :c]`, depending on the statistics.
  A path's step is now compiled in path order. Client-side change.
- **A zero-length property-path match could be lost in RDF4J's fallback evaluation.** The fallback
  skipped RDF4J's optimizer pipeline, which RDF4J's own SAILs run. In W3C `pp35`
  (`GRAPH ?g { ?s :p1* ?t } FILTER(?g = <ng-01.ttl>)`) the filter was never folded into a constant
  graph, the path ran with `?g` unbound, and RDF4J's `ZeroLengthPathIteration`, which deduplicates
  nodes across graphs, dropped `:a :p1* :a`. The fallback now optimizes the query first; `pp35`
  passes. Join order and filter pushdown come with it: joins that fall back (a FROM dataset, reads
  inside an open transaction) ran about 20x faster in a 2,000-subject benchmark (569 -> 28 ms).
  With `?g` left unbound, RDF4J's deduplication still returns a zero-length match for only one
  graph, as RDF4J's MemoryStore does. Client-side change.
- **Queries falling back to RDF4J's evaluation failed when they needed a collection factory**
  (a property path inside `GRAPH`, ...) with a `NullPointerException`: RDF4J's strategy factory
  passes on a collection factory only when the SAIL sets one, and RamaSail did not.
- **Triple-term patterns joined with other patterns returned wrong results.** RDF4J places the
  part of `<< s p o >>` that builds or takes apart the triple term before the pattern that uses the
  term, and joins it with whatever precedes it in the group. The compiler paired it with that
  neighbour. So `?a :knows :bob . :carol :claims << ?a :knows :bob >>` returned nothing (the
  reversed order worked); with a constant term the constraint was dropped, returning rows for terms
  nobody claims; nested terms with variables returned nothing; `:carol :claims << ?s ?p ?o >>` also
  returned an empty row for a non-triple object. Every RDF-star query on the RDF4J fallback
  returned nothing: inside a transaction with uncommitted writes, with FROM / FROM NAMED, or with an
  unsupported operator, because RDF4J 5 evaluates triple-term patterns as `rdf:Statement`
  reification there. A new `rama-sail.sail.triple-refs` rewrites these patterns on a copy of the
  query before either path: a constant term becomes a constant of the pattern that uses it (an index
  lookup, as before); any other term is attached to the group member that always binds it, as
  `isTriple` / `sameTerm` filters and binds of its parts (RDF4J's `rdf:subject` etc. functions, now
  also compiled natively). A term no pattern binds raises an error instead of returning nothing.
  Client-side change only.
- **A graph clear and an add of different commits now take effect in commit order.** A clear removes
  the quads stamped at or before it, and the stamps were the committing clients' wall clocks. With
  two writers whose clocks disagreed, a quad added by the one running ahead survived a `CLEAR` /
  `DROP GRAPH` committed after it, and a quad added by the one running behind could be removed by a
  clear committed before it. The indexer now stamps a commit's operations itself when it queues the
  commit, from a clock stored with the queue (new `$$commit-clock` PState) that increases from one
  commit to the next even if the machine's clock does not; the tx-times in a `:commit` record are
  replaced. `rama-sail.bulk`'s `:tx-time` option therefore no longer has an effect. Module-side
  change: update the module. Single-operation depot records keep their writer's stamp and are still
  not ordered across partitions.
- **A malformed depot record no longer takes the indexer down.** The depot accepts any object, and a
  wrong-shaped `*triple-depot` record (missing terms, a non-string term, a non-integer tx-time) threw
  in the indexer, which crashed the worker and was retried forever. The indexer now drops such
  records with a warning. `rama-sail.core/valid-depot-record?` lets direct depot writers check a
  record before appending it.
- **Clearing a large graph no longer freezes the indexer.** `CLEAR GRAPH`, `DROP GRAPH`, `clear()`
  and `:clear-context` depot records deleted every quad of the graph in one microbatch. A microbatch
  that runs past Rama's phase timeout is retried from the start with the same data, so clearing a
  large graph (40,000 quads on a 4-task in-process cluster) never finished and blocked every later
  write. A clear is now registered in a new `$$pending-clears` PState and applied in bounded slices,
  up to 1,000 quads per task per microbatch (`clear-quads-per-microbatch`). Behavior change: a graph
  larger than that empties over several microbatches, so readers can see it partly cleared; the new
  `pending-clear-count` query topology returns 0 when every clear is fully applied, and
  `:sync-commits` waits for it. Module-side: update the module (it adds a PState and a query
  topology). `:del` and clears now share one `delete-quad` operation.
- Bench loader lost data silently: unacknowledged appends overran the depot's append buffer, so
  only 46,393 of the 59,328 triples in the 1,000-product dataset were indexed. It now sends
  acknowledged appends through a sliding window with retries and throws if any append still fails.
  Cluster runs wait for the indexer instead of sleeping for a fixed time, and the reported load time
  now covers the whole load up to fully indexed.
- **Wrong results: ORDER BY, MIN and MAX compared serialized N-Triples strings** (W5):
  `"New York"` sorted before `"New"`, `<item10>` before `<item1>`, `MIN(<a>, "x")` was
  `"x"`, and dates compared as text. They now use term values. Module-side change: redeploy
  the module.
- **Wrong results: REGEX matched escaped text** (W4): `REGEX(?x, "\\d")` never matched a
  digit (also `\\s`, `\\w`, quotes, newlines). Text and pattern are now unescaped.
- **Boolean results vs boolean literals** (W6): `BOUND(?x) = false` was false when `?x` was
  unbound; `BOUND(?x) = true`, `… IN (true)`, `sameTerm(BOUND(?x), true)` threw
  `ClassCastException` (aborting BIND/ORDER BY); `LANG(true)` was an error.
- **Locale-dependent canonical numbers** (W9): a JVM with e.g. a German default locale stored
  `"1,0"^^xsd:double`; language ranges were lower-cased with the default locale (Turkish
  dotless i). Canonical forms now use `Locale/ROOT`.
- **Data loss: CLEAR/DROP after a bulk commit left most quads behind.** Each op of a commit
  was stamped one millisecond later than the previous one, dating large commits seconds into
  the future, so a subsequent clear (which deletes only quads not newer than itself) skipped
  them. A commit now uses at most two stamps regardless of size.
- **Data loss: `CLEAR GRAPH g` + re-inserting unchanged quads in one transaction deleted
  them** (the "replace graph" pattern). Re-adding an existing quad now refreshes its creation
  stamp. Module-side change: redeploy the module.
- **Data loss: `remove(s, null, null, (Resource) null)` inside a transaction also cancelled
  uncommitted adds of matching statements in every named graph**; a null context now means
  the default graph only.
- **Wrong results: self-joins dropped every `?a = ?b` row.** `?a :p ?o . ?b :p ?o` (and the
  same with `FILTER(?a <= ?b)` / `>=`) never returned a triple joined with itself, so a
  predicate with unique objects returned no rows at all. Module-side change: redeploy the module.
- **Wrong results: `SELECT DISTINCT … ORDER BY … LIMIT n` returned arbitrary rows.** DISTINCT
  discarded the ORDER BY order; it now keeps the first occurrence of each row in order.
  Module-side change.
- **Wrong results: `GRAPH ?g { … }` also matched the default graph** (with `?g` left unbound).
  It now ranges over named graphs only; property paths inside `GRAPH` fall back to RDF4J
  until the path operators carry a graph. Module-side change.
- **Wrong results: the optimizer treated variables that may be unbound as always bound.**
  Four rewrites could change answers on queries with OPTIONAL, UNION, BIND, VALUES or
  subqueries: a FILTER pushed onto an OPTIONAL side (dropping rows); a property lookup
  rewritten so it overwrote an OPTIONAL-bound value or dropped rows whose lookup variable was
  unbound; join reordering keying hash joins on possibly-unbound variables; and a self-join
  FILTER folded into a subquery that hides its variables. All rewrites now use one shared
  always-bound / possibly-bound analysis. Client-side only.
- **Wrong results: self-join `<`/`<=`/`>`/`>=` paired blank nodes and triple terms** by
  string order, while the same FILTER evaluated normally is a type error for them. The
  self-join now uses the expression engine's comparator, so it always agrees with normal
  evaluation (since the comparator change above, ordering subjects keeps no pair; use
  `STR(?a) < STR(?b)`). Module-side change: redeploy the module.
- **Wrong results: two OPTIONALs sharing a variable could be applied in the wrong order.**
  When the optimizer folds a chain of OPTIONALs into one multi-left-join, the optionals ran
  concurrently and were applied in whichever order they finished; OPTIONALs that share a
  variable do not commute, so e.g. `OPTIONAL { … ?a } OPTIONAL { ?a :s ?e }` could return the
  second pattern's rows instead of the first's. Module-side change: redeploy the module.
- **Wrong results: UNION (and projected subqueries) could drop duplicate rows**, depending on
  timing: when a branch that returns a set (an empty group `{}`, or a basic graph pattern)
  finished first, the result combiner de-duplicated the other branch. Module-side change:
  redeploy the module.
- **Query planning could crash with `ArithmeticException: long overflow`.** The cost model's
  capped multiplication fell back to checked long arithmetic, so two large estimates (e.g. a
  cross product inside a join chain) overflowed instead of capping. BSBM QJ1/QJ3 failed to plan
  whenever no statistics were available (e.g. a fresh store). Estimates are now capped in
  floating point.
- Repeated variables in a pattern (`?x <knows> ?x`) no longer match everything.
- ORDER BY no longer crashes on mixed-type columns; term-type ordering follows the spec.
- Self-join FILTER rewrite no longer moves filters incorrectly through UNION / OPTIONAL / SLICE.
- Unsupported constructs (FunctionCall, `IN`, non-BGP triple-ref partners, aliasing projections
  such as `SELECT (?x AS ?y)` and CONSTRUCT) now fail fast and fall back to RDF4J instead of
  silently returning empty results.
- `FROM` / `FROM NAMED` dataset clauses are no longer silently ignored.
- Joins no longer drop rows with unbound join variables.
- `hasStatement` wildcard-context read-your-own-writes hole.
- Indexer statistics races, missing `$$global-stats` counter maintenance, and un-pruned empty
  containers after deletes; `:clear-ns` now clears all partitions; sync-commit barrier derived
  from depot end-offsets.
- Two N-Triples serializer round-trip bugs: NUL-character (U+0000) corruption, and a
  `StringIndexOutOfBounds` crash on `>>` inside a literal within a nested `<< … >>` term.
- `get-plan-vars` miscomputed variables for `:bind` and `:group` (latent join-planning bug).
- LIMIT pushdown fenced to semantics-preserving cases; join-order DP capped (Θ(3ⁿ) → greedy above
  12 relations) with planning moved inside the query timeout.

### Removed
- Dead code (Nov 19, 2026 analysis): `expr/compare-order-keys`, `query.helpers/colocated-join-local`,
  `serialization/triple->tuple` (no callers), the module's `:triple-ref` plan case (compilation
  throws on a TripleRef first), the duplicate `+vec-union-combiner` (same as `+vec-concat-combiner`),
  unreachable `nil` checks in the type-view topologies and `batch-lookup`, the optimizer's 2-plan
  branch in DP join ordering, and unused requires, imports, refers and parameters. Module-side
  change: redeploy the module.
- The `addStatement` check rejecting a triple term as context: RDF4J 6 cannot pass one.
- Dead BNode-skolemization machinery and the unused `bnode-map` transaction atom.

## 0.1.0 — Initial implementation

### Added
- Quad storage with four index PStates (SPOC, POSC, OSPC, CSPO)
- SPARQL query engine: BGP, JOIN, OPTIONAL, UNION, FILTER, ORDER BY, GROUP BY, BIND, VALUES, DISTINCT, LIMIT/OFFSET, ASK, CONSTRUCT, DESCRIBE
- RDF-Star triple term support — storage, query, and decomposition of `<< s p o >>` terms
- Property paths: `+` (one-or-more), `*` (zero-or-more), `?` (zero-or-one), `/` (sequence), `|` (alternative), `^` (inverse)
- Query optimizer: cardinality-based join ordering, filter pushdown, LIMIT pushdown, self-join optimization, colocated subject joins, batch property lookups
- Per-predicate and global cardinality statistics for adaptive query planning
- SPARQL HTTP endpoint (W3C SPARQL Protocol compatible)
- RDF4J SAIL compliance: 40/40 RDFStoreTest passing
- W3C SPARQL 1.1 property path conformance: 29/33 tests passing
- W3C SPARQL 1.2 triple term conformance: 5/41 tests passing (36 quarantined pending RDF4J parser support)
- Prometheus observability: `/metrics`, `/health`, query latency histograms, connection tracking
- Transaction support with snapshot isolation, rollback, and idempotent add/delete
- Namespace prefix management with SPARQL Protocol support
- Physical deletes with index removal across all four indices
- Composable module building blocks for extending the base module

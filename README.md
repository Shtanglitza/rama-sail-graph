# rama-sail-graph

[![CI](https://github.com/Shtanglitza/rama-sail-graph/actions/workflows/ci.yml/badge.svg)](https://github.com/Shtanglitza/rama-sail-graph/actions/workflows/ci.yml)

> **Status: Public Preview** — This project is functional and tested but not yet production-hardened. APIs may change. Feedback and contributions welcome.

A Rama-backed RDF quad store with SPARQL query evaluation and HTTP endpoint.

## Overview

rama-sail-graph integrates the [Rama](https://redplanetlabs.com/rama) distributed data processing framework with the [RDF4J](https://rdf4j.org/) SAIL API, enabling distributed RDF quad storage with SPARQL query support.

### Features

- **Quad Storage**: Four index PStates (SPOC, POSC, OSPC, CSPO) for efficient lookups across any access pattern
- **SPARQL Query Engine**: Server-side query execution via Rama topologies — joins, filters, aggregates, ORDER BY, OPTIONAL, UNION, BIND, VALUES, ASK
- **RDF 1.2 / SPARQL 1.2 triple terms and reified triples**: Store triple terms (`<<( s p o )>>`) and query statements about statements (`<< s p o >> :source ?x`, `~ ?reifier`, `{| ... |}` annotations), for provenance, confidence and temporal annotations
- **Query Optimization**: Cardinality-based join ordering, self-join optimization, colocated subject joins, batch property lookups, materialized type views
- **Statistics**: Per-predicate and global cardinality tracking for adaptive query planning
- **Physical Deletes**: Idempotent add/delete with physical index removal
- **SPARQL HTTP Endpoint**: W3C SPARQL Protocol compatible, works with tools like gdotv
- **Graph Store Protocol**: SPARQL 1.1 Graph Store HTTP Protocol at `/data` — GET, PUT, POST and DELETE a whole graph; uploads stream through the bulk loader
- **JSON-LD**: CONSTRUCT/DESCRIBE results, Graph Store reads and writes, and `bulk/load-file!` (`.jsonld`), next to Turtle, N-Triples and RDF/XML
- **Observability**: Prometheus metrics (`/metrics`), health checks (`/health`), query latency histograms, connection tracking
- **Namespace Management**: Full prefix/IRI namespace support

### API Stability

| Tier | Namespaces | Guarantee |
|------|-----------|-----------|
| **Stable** | `rama-sail.core`, `rama-sail.sail.adapter`, `rama-sail.server.connection`, `rama-sail.server.sparql` | Semver-protected. Breaking changes require major version bump. |
| **Extension** | `rama-sail.module.*`, `rama-sail.metrics`, `rama-sail.metrics-server` | Documented and supported, may evolve with notice in CHANGELOG. |
| **Internal** | `rama-sail.query.*`, `rama-sail.sail.compilation`, `rama-sail.sail.optimization`, `rama-sail.sail.serialization`, `rama-sail.errors` | No stability guarantees. May change without notice. |

## Quick Start

### Prerequisites

- Java 25+ (RDF4J 6 requires it). The Rama workers run the module, which does not load RDF4J, so they need only what Rama requires
- [Leiningen](https://leiningen.org/)
- Rama 1.10.0 or later (see [Rama installation](https://redplanetlabs.com/docs)); the module jar carries Ring 1.15 / Jetty 12 classes, which match Rama 1.10 and not earlier releases

### Open Source And Commercial Use

This project is open source under the Apache License 2.0.

You can use, modify, and ship this code in commercial products, subject to Apache 2.0 notice requirements. However, this project depends on Rama, which has its own platform licensing terms. Per Red Planet Labs, Rama includes an embedded free license for clusters up to two Supervisor nodes; larger clusters require a separate paid license.

### Installation

There is no published Maven/Clojars artifact yet — consume the library directly from GitHub as a git dependency.

**deps.edn (git dependency):**
```clojure
{:deps {io.github.Shtanglitza/rama-sail-graph
        {:git/sha "<full-40-char-commit-sha>"}}}
```
Pin `:git/sha` to a commit on `main`. Add a matching `:git/tag` once release tags are published.

**Leiningen:** Leiningen has no native git-dependency support. Clone the repo and install it into your local Maven cache:
```bash
git clone https://github.com/Shtanglitza/rama-sail-graph.git
cd rama-sail-graph
lein install
```
Then add the locally installed coordinate to `project.clj`:
```clojure
[rama-sail-graph "0.2.0-SNAPSHOT"]
```

> **Note:** Rama 1.10.0 (with Clojure 1.12.6) is required at runtime. Add the [Red Planet Labs Maven repository](https://nexus.redplanetlabs.com/repository/maven-public-releases) to resolve the Rama dependency.

### Build & Test

```bash
# Check compilation (~30s)
lein check

# Run unit tests (no Rama cluster needed)
lein test :unit

# Run the integration tests CI runs (in-process Rama cluster); CI runs the two halves,
# :integration-module and :integration-sail, as parallel jobs
lein test :integration

# Run full test suite (~2-5min, starts in-process Rama cluster)
lein test

# Run RDF4J SAIL compliance tests only
lein test :only rama-sail.sail.compliance-test

# Run triple term / reified triple integration tests
lein test :only rama-sail.sail.reified-triples-test

# Run the W3C conformance suites (SPARQL 1.2, RDF 1.2 formats, SPARQL 1.1 property paths)
lein test :w3c
```

### SPARQL HTTP Endpoint

```bash
# Start with in-process cluster (dev mode). Read-only, and reachable from this machine only, by default.
lein run -m rama-sail.server.sparql -- --port 7200 --mode ipc

# Start with external Rama cluster
lein run -m rama-sail.server.sparql -- --port 7200 --mode cluster --host localhost --rama-port 1973

# Enable SPARQL UPDATE (off by default), require a Bearer token, and restrict CORS
lein run -m rama-sail.server.sparql -- --port 7200 --mode ipc \
  --allow-updates --auth-token s3cret --cors-origin https://app.example

# Query
curl -G http://localhost:7200/sparql --data-urlencode "query=SELECT * WHERE { ?s ?p ?o } LIMIT 10"

# Update (only when the server was started with --allow-updates + --auth-token)
curl -X POST http://localhost:7200/sparql \
  -H "Authorization: Bearer s3cret" \
  -H "Content-Type: application/sparql-update" \
  --data 'INSERT DATA { <http://ex/a> <http://ex/b> <http://ex/c> }'
```

Server flags:

| Flag | Default | Purpose |
|------|---------|---------|
| `--allow-updates` | off | Enable SPARQL UPDATE and Graph Store writes; otherwise they return `403`. |
| `--auth-token <t>` | none | When set, UPDATE and Graph Store writes require `Authorization: Bearer <t>` (else `401`). |
| `--cors-origin <o>` | `*` | Value for `Access-Control-Allow-Origin`; set a specific origin when updates are enabled. |
| `--sync-commits` | off | SPARQL UPDATE returns only once the change is visible to queries (read-your-own-writes), on an in-process cluster and on a real one. Without it an update returns as soon as it is stored and becomes visible a microbatch later (about 0.5 s on the Docker cluster). Graph Store writes always wait. See `X-Rama-Visible` below. |
| `--bind <addr>` | `127.0.0.1` | Address the HTTP server listens on. The default accepts connections from this machine only; `0.0.0.0` listens on every interface (the Docker image does this inside the container). |
| `--max-body <bytes>` | `10485760` (10 MB) | Largest `/sparql` request body, and largest JSON-LD body anywhere (the JSON-LD parser reads a document whole); a larger one is `413`. `0` = no limit. Other Graph Store bodies stream into the bulk loader and are not limited. |
| `--max-concurrent <n>` | `32` | `/sparql` and Graph Store requests running at once. A request that finds no free slot within 1 s gets `503` with `Retry-After: 1`. `/health` and `/metrics` are never limited. `0` = no limit. |
| `--host <h>`, `--rama-port <p>` | `localhost`, `1973` | The Rama conductor, in `--mode cluster`. |

**`X-Rama-Visible`.** A write that waits until queries can see it (SPARQL UPDATE with `--sync-commits`, every Graph Store write) answers with `X-Rama-Visible: true`. If that wait times out (after the query timeout, 60 s, for an update; after an hour for a Graph Store write), the write still succeeds, because it is stored and will be applied, but the header is `false`: a query sent now may not see it yet. Without `--sync-commits` an update has no header. Applications that embed the SAIL read the same flag with `rama-sail.sail.adapter/commit-visible?` on their connection.

> **Note:** The endpoint is **read-only by default** — a form-encoded POST is a CORS "simple request", so leaving UPDATE open would let any web page issue `DELETE WHERE { ?s ?p ?o }`. Enable writes explicitly with `--allow-updates`, and gate them with `--auth-token` and a non-wildcard `--cors-origin`. It listens on `127.0.0.1` unless `--bind` says otherwise, caps `/sparql` and JSON-LD bodies (`--max-body`) and concurrent requests (`--max-concurrent`), and compares the token in constant time. It still provides no per-client rate limiting or transport security (TLS); front it with a reverse proxy for internet-facing deployments.

#### Graph Store Protocol

`/data` (also at `/rdf-graphs/service`, where RDF4J clients look) implements the [SPARQL 1.1 Graph Store HTTP Protocol](https://www.w3.org/TR/sparql11-http-rdf-update/) with indirect identification: `?graph=<IRI>` names a graph, `?default` the default graph.

```bash
# Replace a graph with a file (201 if the graph is new, else 204)
curl -X PUT "http://localhost:7200/data?graph=http%3A%2F%2Fex%2Fg" \
  -H "Authorization: Bearer s3cret" -H "Content-Type: application/n-triples" --data-binary @data.nt

# Add to a graph, read it back, drop it
curl -X POST "http://localhost:7200/data?default" \
  -H "Authorization: Bearer s3cret" -H "Content-Type: text/turtle" --data-binary @more.ttl
curl -H "Accept: text/turtle" "http://localhost:7200/data?graph=http%3A%2F%2Fex%2Fg"
curl -X DELETE -H "Authorization: Bearer s3cret" "http://localhost:7200/data?graph=http%3A%2F%2Fex%2Fg"
```

- Writes are gated like SPARQL UPDATE (`--allow-updates`, `--auth-token`) and return once the indexer has applied them, so a query sent after the response sees the change. The response says so with `X-Rama-Visible: true`; `false` means the wait timed out and the write will apply later.
- A body is Turtle, N-Triples, RDF/XML or JSON-LD; anything else, `text/plain` included, is `415`. Quad formats (TriG, N-Quads) are rejected because the request already names the graph, and so is a JSON-LD body that puts triples in a named graph of its own (`400`). Relative IRIs resolve against the graph IRI; for `?default`, against the request URL, so they depend on the host name the client used.
- GET answers in the format the `Accept` header asks for: Turtle by default, or N-Triples, RDF/XML or JSON-LD (`application/ld+json`). CONSTRUCT and DESCRIBE on `/sparql` negotiate the same way.
- POST streams the body into the [bulk loader](#bulk-loading). If the body stops parsing partway, the response is `400` and the 5,000-triple chunks appended before the error stay; the message says how many triples that was.
- PUT spools the body to a temp file and parses it before touching the graph, so a malformed body changes nothing. The graph is then cleared and loaded: readers see the old graph, then an empty one filling up. PUT is not atomic.
- A named graph with no triples does not exist: GET and DELETE of it are `404`. The default graph always exists. POST to `/data` with no graph (a new graph with a server-chosen IRI) is not supported.
- Writes to one graph are serialized within one server, not against other writers (SPARQL UPDATE, another server).

### Docker

The [Dockerfile](Dockerfile) builds the module and the SPARQL server from source. No image is published: Rama's licence does not allow redistributing Rama, so `docker build` downloads the Rama release from Red Planet Labs on your machine and checks its SHA-256. The image runs either way:

**One container, in-process cluster.** Quick to start; the data is lost when the container stops.

```bash
docker build -t rama-sail-graph:local .
docker run --rm -p 127.0.0.1:7200:7200 -e SPARQL_AUTH_TOKEN=s3cret rama-sail-graph:local ipc
```

**Single-node Rama cluster** ([docker-compose.yml](docker-compose.yml)): ZooKeeper, a conductor, one supervisor, a one-shot job that deploys the module, and the SPARQL server in `--mode cluster`. The data persists in Docker volumes. One supervisor stays within Rama's free licence (up to two nodes).

```bash
SPARQL_AUTH_TOKEN=s3cret docker compose up -d --build   # first start: builds, deploys the module
curl http://localhost:7200/health                       # once `docker compose ps` shows sparql healthy
docker compose down                                     # stop; `down -v` also deletes the data
```

To run new code (after a `git pull`) and keep the data, rebuild, update the module, then restart the SPARQL server on the new image. The server compiles query plans for the module, so the two should run the same code:

```bash
docker compose build && docker compose run --rm deploy update && docker compose up -d
```

The Rama Cluster UI is at http://localhost:8888. Ports are published on `127.0.0.1` only. Give Docker at least 6 GB of memory: the worker gets 2 GB by default.

| Variable | Default | Purpose |
|----------|---------|---------|
| `SPARQL_AUTH_TOKEN` | none | Bearer token for writes (`--auth-token`). Setting it also enables writes. |
| `SPARQL_ALLOW_UPDATES` | `true` with a token, else `false` | `true` without a token opens writes to anyone who can reach the port, web pages included (see the note above). |
| `SPARQL_CORS_ORIGIN` | `*` | `--cors-origin` |
| `SPARQL_BIND` | `0.0.0.0` | `--bind` inside the container. The port is published on `127.0.0.1` of the host, so the server is still reachable from your machine only. |
| `SPARQL_MAX_BODY`, `SPARQL_MAX_CONCURRENT` | `10485760`, `32` | `--max-body`, `--max-concurrent` |
| `SPARQL_SYNC_COMMITS` | `true` | SPARQL UPDATE returns once the change is visible to queries (`--sync-commits`), about 0.3 s per update on the Docker cluster (one writer, otherwise idle laptop, Dec 2, 2026; more under concurrent writers). `false` returns as soon as the update is stored (about 10 ms), which suits bulk loads with no reads in between. |
| `SPARQL_JAVA_OPTS` | `-Xss6m -Xmx3g` (`ipc`), `-Xss6m -Xmx1g` (cluster) | SPARQL server JVM options |
| `RAMA_WORKER_JAVA_OPTS` | `-Xmx2g` | Rama worker JVM options, applied when the module is first deployed |
| `RAMA_TASKS`, `RAMA_THREADS` | `4`, `2` | Module parallelism, applied when the module is first deployed |
| `RAMA_WORKERS` | `1` (`2` in the two-worker file) | Worker processes, applied when the module is first deployed; the deploy waits for as many supervisors |

Other clients of the cluster must run on the compose network: the Rama client connects to the supervisor by its container host name.

**Two workers on one host** ([docker-compose.two-workers.yml](docker-compose.two-workers.yml)) adds a second supervisor and deploys the module on two worker processes, so its tasks run in two JVMs (still within the free licence). It gives no extra capacity on one machine; it is how the commit barrier was checked across processes. The worker count is fixed when the module is launched, so switching to or from it needs `down -v`.

```bash
export COMPOSE_FILE=docker-compose.yml:docker-compose.two-workers.yml
SPARQL_AUTH_TOKEN=s3cret docker compose up -d --build
docker/ryow-stress.py s3cret --threads 8 --rounds 10   # write, then read it back at once
```

The script writes through SPARQL UPDATE (with `--sync-commits`) and the Graph Store protocol, and after every write reads it back at once by subject, by predicate and object, and per graph: three indexes partitioned by different keys, so the reads go to other tasks than the one that queued the write. Checked Dec 2, 2026 (Rama 1.10.0, 4 tasks, Docker Desktop on a laptop), every write answered `X-Rama-Visible: true` and no read missed its write:

| Setup | Run | Writes | Reads checked | Stale reads |
|-------|-----|--------|---------------|-------------|
| 2 workers (1 GB each) | 1 writer, 20 rounds | 140 | 400 | 0 |
| | 8 writers, 10 rounds each | 560 | 1,600 | 0 |
| | 4 writers, 12,000-triple commits and clears (several microbatches each) | 148 | 416 | 0 |
| 1 worker (2 GB) | 1 writer, 20 rounds | 140 | 400 | 0 |
| | 8 writers, 10 rounds each | 560 | 1,600 | 0 |

As a control, with `SPARQL_SYNC_COMMITS=false` 70 of 90 reads missed. A second worker process barely changed write latency: in the 1-writer and 8-writer runs the median per UPDATE and per small Graph Store write stayed within the spread of the one-worker runs. (The laptop was busy during these runs, so their absolute times, about 1 s per UPDATE, overstate it; see `SPARQL_SYNC_COMMITS` above.) A multi-machine cluster has not been tested.

**Logs.** `docker compose logs -f` shows every service. The conductor's and supervisor's lines carry the Rama log file they come from: `[worker-3001.log]` is the worker that runs the module (topology and query errors), `[supervisor.log]` and `[conductor.log]` the daemons. The files themselves are kept in the `conductor-logs` and `supervisor-logs` volumes (`/opt/rama/logs`). The SPARQL server logs warnings and errors; request counts and latencies are at `/metrics`.

**Data.** The PStates (RocksDB) live on the supervisor, in the `supervisor-data` volume under `/var/lib/rama/objects/`; the conductor's volume holds the module jars. An empty module takes about 1.4 GB there, mostly space RocksDB reserves ahead for each PState and task.

**Stopping.** Rama's daemons ignore SIGTERM, so `docker compose stop` ends them with SIGKILL after Docker's grace period (exit code 137). That is expected: Rama syncs each microbatch to disk before it counts as done.

## Usage

### Rama Module (Direct)

```clojure
(require '[com.rpl.rama :as rama])
(require '[rama-sail.core :as core])

;; In-process cluster (dev/test)
(with-open [ipc (com.rpl.rama.test/create-ipc)]
  (com.rpl.rama.test/launch-module! ipc core/RdfStorageModule {:tasks 4 :threads 2})
  (let [module-name (rama/get-module-name core/RdfStorageModule)
        depot (rama/foreign-depot ipc module-name "*triple-depot")]
    ;; Add triples. A record is [op [s p o c]] or [op [s p o c] tx-time-millis], op :add / :del
    ;; (four string terms) or :clear-context (graph in the fourth position), or
    ;; [:commit [record ...]] to have up to 10,000 of them accepted all-or-nothing and applied in
    ;; order (the indexer stamps them itself: a tx-time inside a commit is ignored). The indexer
    ;; drops anything else with a warning; core/valid-depot-record? checks a record before appending.
    (rama/foreign-append! depot [:add ["<alice>" "<knows>" "<bob>" "::rama-internal::default-graph"]])
    ;; Query
    (rama/foreign-invoke-query
      (rama/foreign-query ipc module-name "find-triples")
      "<alice>" nil nil nil)))
```

### RDF4J SAIL API

```clojure
(require '[rama-sail.sail.adapter :as sail])
(import '[org.eclipse.rdf4j.repository.sail SailRepository])

(let [rsail (sail/create-rama-sail ipc module-name)
      repo (SailRepository. rsail)]
  (.init repo)
  (with-open [conn (.getConnection repo)]
    ;; Use standard RDF4J API for SPARQL queries
    (let [query (.prepareTupleQuery conn "SELECT * WHERE { ?s ?p ?o } LIMIT 10")]
      (with-open [result (.evaluate query)]
        (doseq [bs (iterator-seq result)]
          (println bs))))))
```

### Bulk Loading

For loading a file, use `rama-sail.bulk` instead of a SAIL transaction. A transaction keeps every statement in client memory until commit; the bulk loader streams the file and appends it as `:commit` depot records, 5,000 quads per round trip, pausing when the indexer's queue is full.

```clojure
(require '[rama-sail.bulk :as bulk])

;; N-Triples, Turtle, TriG, N-Quads, RDF/XML or JSON-LD, by file extension. Returns when
;; everything is queryable.
(bulk/load-file! cluster module-name "data.nt")
;; => {:count 1005547, :time-ms ..., :triples-per-sec ..., :total-time-ms ...}

;; Apply faster for the duration of this load (store-wide while it runs, see below)
(bulk/load-file! cluster module-name "data.nt" :commit-ops-per-microbatch 30000)

;; Or from any sequence of [s p o c] canonical term strings
(bulk/load-quads! cluster module-name quads)
```

Ingest speed is set by three things, which a profile of the indexer identified (it spends most of a load committing microbatches to disk, not indexing):

- **Module launch options** (`core/indexer-launch-options`): 5,000 records per depot partition per microbatch and a PState flush batch of 100,000 paths, instead of Rama's defaults. They are applied when the module is first launched. A module that is *updated* keeps the options it was launched with: set `depot.microbatch.max.records` on `*triple-depot` and `topology.microbatch.pstate.flush.path.count` on the `indexer` topology with Rama's dynamic-option command or UI.
- **The apply budget** for queued commits, `commit-ops-per-microbatch` (default 10,000). `(core/set-indexer-option! depot :commit-ops-per-microbatch n)` changes it at runtime, and `:commit-ops-per-microbatch` on a bulk load raises it for that load. One microbatch must finish well inside Rama's microbatch phase timeout, or it is retried forever, so raise it only on a cluster where you have measured how long a microbatch takes. A microbatch also holds its pending writes in the worker's heap: loading the 1M-triple BSBM dataset (Dec 2, 2026), the live heap of a worker with Rama's default 4 GB peaked at 2.7 GB with a budget of 30,000 (116 s) and at 3.6 GB with 60,000 (91 s). Above 30,000, give the workers more heap (`worker.child.opts`) first. The Docker setup gives its worker 2 GB (`RAMA_WORKER_JAVA_OPTS`), which was not measured under a bulk load: raise it before raising the budget there.
- **Disk sync cost.** Every microbatch ends with RocksDB writes and fsyncs. The figures below are from a laptop running macOS, where fsync is slow.

### Triple Terms and Reified Triples (RDF 1.2 / SPARQL 1.2)

A triple term `<<( s p o )>>` is a value that denotes a triple; RDF 1.2 allows it as an object. Statements about a triple go through a reifier, a resource that `rdf:reifies` the triple term, and SPARQL 1.2 reads `<< s p o >>` as such a reifier:

```sparql
# Data: a reifier of <alice knows bob>, with a confidence and a source
INSERT DATA {
  <http://ex/alice> <http://ex/knows> <http://ex/bob> ~ <http://ex/r1>
      {| <http://ex/confidence> 0.95 ; <http://ex/source> <http://ex/hr> |} .
}

# All statements about the triple (including the reifier's rdf:reifies)
SELECT ?pred ?val WHERE {
  << <http://ex/alice> <http://ex/knows> <http://ex/bob> >> ?pred ?val .
}

# Decompose: which triples have a confidence above 0.8
SELECT ?s ?p ?o ?confidence WHERE {
  << ?s ?p ?o >> <http://ex/confidence> ?confidence .
  FILTER(?confidence > 0.8)
}

# The reifier itself, and triple terms as plain values
SELECT ?r ?t WHERE {
  << <http://ex/alice> <http://ex/knows> <http://ex/bob> ~ ?r >> <http://ex/source> <http://ex/hr> .
  ?r <http://www.w3.org/1999/02/22-rdf-syntax-ns#reifies> ?t .
  FILTER(isTRIPLE(?t) && SUBJECT(?t) = <http://ex/alice>)
}
```

Triple terms are stored as values in all four quad indexes, using the canonical string `<< <s> <p> <o> >>`, and may nest (in object position). A constant triple term is an index lookup; `<< s p o >>` with a selective annotation such as `:source :hr` starts from that annotation and looks up `rdf:reifies` per reifier.

**Before upgrading to RDF4J 6 (RDF 1.2).** Only a store written by an RDF4J 5 version that holds triple terms in subject position (`<< s p o >> :source :hr`) needs this; RDF 1.2 allows a triple term only as an object. Rewrite such data with `rama-sail.migrate` while the store still runs the RDF4J 5 release: each `<< s p o >> :x :y g` becomes `R rdf:reifies << s p o >> g` plus `R :x :y g`, with one blank-node reifier per distinct triple term (the namespace docstring has the details). RDF4J 6 answers the original queries through the reifier.

<details>
<summary>Migration procedure</summary>

Plan the migration and the upgrade as one maintenance window. Once the data is migrated, the RDF4J 5 server no longer answers RDF-star queries such as `<< :a :knows :b >> :source ?s` (they now read `?r rdf:reifies << :a :knows :b >> ; :source ?s`); RDF4J 6 answers the original query again, because RDF 1.2 SPARQL reads it through the reifier. In order:

1. Update the running module to the last RDF4J 5 release, the first with `rama-sail.migrate` (`rama deploy --action update --jar <that release's jar> --module rama-sail.core/RdfStorageModule`). It adds the read-only `triple-term-quads` query the migration uses; without it the migration stops with an error saying so. The data stays in place.
2. Stop every writer: the SPARQL server and any loaders. The migration reads a page, then writes its rewrite.
3. From a Clojure REPL with that release on the classpath, connect to the cluster and run a dry run, then the migration:

   ```clojure
   (require '[com.rpl.rama :as rama] 'rama-sail.core '[rama-sail.migrate :as migrate])
   (def cluster (rama/open-cluster-manager {"conductor.host" "conductor-host" "conductor.port" 1973}))
   (migrate/dry-run cluster "rama-sail.core/RdfStorageModule")   ;; {:quads n :reifiers n :nested n :samples [...]}
   (migrate/migrate! cluster "rama-sail.core/RdfStorageModule")  ;; rewrites, waits, checks: (:quads (:remaining result)) is 0
   ```

   Review `:samples`, and `:nested` if it is not 0, before running `migrate!`: `:nested` counts quads with a triple term inside the subject of another triple term, whose rewrite changes what the outer term denotes. If `:remaining` is not 0, a writer was still running: stop it and run `migrate!` again.
4. Deploy the RDF4J 6 release and restart the writers.

On a single-node local cluster, a store with 150K quads, 100K of them with a triple term as subject, took 6 s for the dry run and 78 s for the migration.

</details>

## Architecture

### Storage Layer (`core.clj`, `module/`)

Rama module with quad-based storage using four complementary indices. The module is defined in `core.clj` and assembled from composable building blocks in `module/indexer.clj` (PStates, ETL), `module/namespaces.clj` (prefix management), and `module/queries.clj` (query topologies):

| Index | Structure | Optimized For |
|-------|-----------|---------------|
| `$$spoc` | S -> P -> O -> {C} | Subject-based lookups |
| `$$posc` | P -> O -> S -> {C} | Predicate/object lookups |
| `$$ospc` | O -> S -> P -> {C} | Object-based lookups |
| `$$cspo` | C -> S -> P -> {O} | Named graph queries |

Deletion uses physical index removal — deleted quads are removed from all four indices immediately. Adds and deletes are idempotent (set semantics for indices, `$$quad-tx-time` tracking for statistics correctness).

A SAIL `commit()` appends the whole commit as one `[:commit [op ...]]` depot record (one per 5,000 operations for larger commits), so it is accepted all-or-nothing in one round trip. All commit records go to a single depot partition, the commit log; the indexer stores them in `$$commit-queue` and applies up to `commit-ops-per-microbatch` operations (default 10,000, adjustable at runtime) per microbatch, oldest commit first, so commits take effect in append order. A commit within that budget is fully applied in the microbatch that receives it; a larger one becomes visible over several microbatches, and `pending-commit-count` returns 0 once every commit is applied.

The indexer stamps the operations of a commit when it queues the commit, from a clock it keeps on the commit-log task (`:commit-clock` in `$$indexer-config`: its wall clock in milliseconds, forced to increase from one commit to the next). A graph clear removes the quads stamped at or before it, so a clear removes every quad committed before it and no quad committed after it, whatever the clocks of the committing clients say; the tx-times a writer puts in a commit record are replaced. Within a commit, operations take effect in the order they are listed.

Single-operation records appended directly to the depot are applied immediately and keep the tx-time their writer gave them (the indexer's time if they have none). They are not ordered against queued commits, nor against each other across depot partitions: between a directly appended add and a directly appended clear only those stamps decide, and an add that the indexer reads after the clear has finished stays. Use commit records when the order of a clear and an add matters.

Clearing a graph (`CLEAR GRAPH`, `DROP GRAPH`, `clear()`, or a `:clear-context` depot record) is applied in bounded slices: the indexer registers the clear in `$$pending-clears` and deletes up to `clear-quads-per-microbatch` quads (default 1,000) per task per microbatch until the graph is empty. A small graph is still gone in the microbatch that carries its clear. A large one empties over several microbatches, during which readers see part of it; the `pending-clear-count` query topology returns 0 once every clear is fully applied.

A commit returns once its records are stored, before the indexer applies them. To wait until the change is visible, create the SAIL with `:sync-commits true` (`--sync-commits` on the server). On a real cluster this compares the depot partitions' end offsets with the indexers' processed offsets (`rama/microbatch-depot-info`), then waits until no commit or clear is queued; an in-process cluster uses Rama's test API. The commit is durable before the wait starts, so if the wait times out (after `:sync-timeout-ms`, default the query timeout) the commit still succeeds and a warning is logged. Because the wait covers everything appended before it and the queued work, on a busy store a commit also waits for other writers' commits. The bound exists because a microbatch that runs past Rama's phase timeout is retried from the start with the same data, so an unbounded clear of a large graph would block the indexer.

### Query Topologies

| Topology | Purpose |
|----------|---------|
| `find-triples` | Pattern matching across indices |
| `find-bgp` | Basic Graph Pattern evaluation |
| `join` / `left-join` | Hash join / left outer join |
| `semi-join` | `FILTER EXISTS`, `FILTER NOT EXISTS` and `MINUS` |
| `union` | UNION operator |
| `filter` | Expression evaluation (distributed) |
| `project` / `distinct` / `slice` | Projection, dedup, pagination |
| `order` | ORDER BY with ASC/DESC |
| `bind` | BIND expressions |
| `group` | GROUP BY with aggregates (COUNT, SUM, AVG, MIN, MAX) |
| `self-join` | Optimized same-predicate joins |
| `colocated-subject-join` | Partition-local subject joins |
| `batch-lookup` | Batch property fetching |
| `ask-result` | Boolean ASK query support |
| `arbitrary-length-path` | Property path `+`/`*` (transitive closure) |
| `zero-length-path` | Property path `?` (zero-or-one) |
| `execute-plan` | Recursive plan executor |

### Triple Term Support

Triple terms (`<< s p o >>`) are handled across the stack:

| Layer | What | How |
|-------|------|-----|
| **Storage** | Triple terms in object position | Stored as canonical strings in all 4 indexes, O(1) hash lookups |
| **Compilation** | `TripleRef`, `ReifiedTripleRef`, `AnnotationTripleRef` algebra nodes | Paired with the pattern that binds the term (`rama-sail.sail.triple-refs`): a constant term becomes that pattern's constant, a term with variables becomes filter+bind over it |
| **Expressions** | `isTRIPLE`, `SUBJECT`/`PREDICATE`/`OBJECT`, `TRIPLE()` | Evaluated on canonical strings in the module |
| **Serialization** | RDF4J `TripleTerm` <-> string | `val->str` / `str->val`; a triple term in subject position (data written before RDF 1.2) is an error naming `rama-sail.migrate` |

### RDF4J SAIL Compliance

RamaSail passes 41 of 41 tests in the RDF4J **RDFStoreTest** compliance suite (`rdf4j-sail-testsuite` 6.1.0), which validates:

- Statement CRUD (add, remove, get, has) with pattern matching and wildcards
- Value round-trips (IRIs, BNodes, typed literals, decimals, timezones, long URIs/literals)
- Named graph / context management (add to context, list contexts, clear)
- Transaction semantics (commit, rollback, isolation)
- Namespace management (get, set, remove, clear)
- Duplicate handling and statement counting
- Concurrent add-while-querying
- Dual connections — two separate `SailConnection` instances operating concurrently on the same store, each maintaining independent transaction state
- BNode reuse — blank node identity preserved when the same BNode is used across multiple statements within a connection

**Transaction isolation.** RamaSail supports `NONE`, `READ_UNCOMMITTED` and `READ_COMMITTED` (the default), and passes RDF4J's **SailIsolationLevelTest** for them (10 of 10). A transaction's operations are buffered on its connection until commit, so no transaction sees another's uncommitted data. `begin()` with `SNAPSHOT_READ`, `SNAPSHOT` or `SERIALIZABLE` throws: there is no snapshot of the store and no conflict detection. A query reads the live indices, so it can observe a commit that lands while it runs, including part of a large one, and two transactions that read and then write the same data both succeed. A commit is durable when `commit()` returns but becomes queryable afterwards, when the indexer has applied it.

**SPARQL operators** handled server-side via Rama topologies:

| Supported | Falls Back To RDF4J Local Evaluation | Explicitly Unsupported / Not Yet Working |
|-----------|--------------------------------------|------------------------------------------|
| SELECT, ASK, DESCRIBE, CONSTRUCT | Some shapes of EXISTS, NOT EXISTS and MINUS (below) | SERVICE (federated queries) |
| JOIN, LEFT JOIN (OPTIONAL), UNION | | |
| FILTER (comparisons, logic, regex, IN) | | |
| FILTER EXISTS, FILTER NOT EXISTS, MINUS | | |
| GROUP BY, HAVING, aggregates | | |
| ORDER BY, DISTINCT, REDUCED, LIMIT/OFFSET | | |
| BIND, VALUES, COALESCE, IF | | |
| STR, LANG, DATATYPE, LANGMATCHES | | |
| ISIRI, ISBNODE, ISLITERAL, ISNUMERIC | | |
| SAMETERM, REGEX | | |
| Property paths (`+`, `*`, `?`, `/`, `\|`, `^`) | | |
| Triple terms (`<<( s p o )>>`), reified triples (`<< s p o >>`, `~ ?r`, `{| |}`) | | |
| `isTRIPLE`, `SUBJECT`, `PREDICATE`, `OBJECT`, `TRIPLE()` | | |

Some unsupported operators are automatically handled by falling back to RDF4J's `DefaultEvaluationStrategy`, which evaluates locally via `getStatements`. This ensures correct results but without distributed execution benefits: it makes one store round trip per pattern and binding, so it can be many times slower. Each fallback logs a warning that names the reason and counts in `ramasail_queries_total{status="fallback"}`. To find them in tests or benchmarks, create the SAIL with `:fallback :error`: such a query then throws instead. `SERVICE` is a special case and is currently rejected explicitly rather than evaluated through fallback.

**`EXISTS`, `NOT EXISTS` and `MINUS`** run in Rama as one semi-join or anti-join, so the inner pattern is evaluated once, not once per row. These shapes still fall back:

- `EXISTS` that is not a condition of its own: under `||`, inside `BIND` or `IF`, or in an `OPTIONAL`'s `FILTER`. `FILTER(a && NOT EXISTS { ... })` is fine.
- An `EXISTS` pattern that uses a variable of the outer row without binding it first, other than in a `FILTER` at its top level: in a nested `FILTER`, a `BIND`, an `OPTIONAL`, a subquery or a property path.
- `MINUS` when every variable the two sides share may be unbound, for example because only an `OPTIONAL` binds it.
- A `FILTER EXISTS` written before an `OPTIONAL`, or any `FILTER` written before a `MINUS`, when a pattern further down the group binds a variable the filter uses. Writing filters at the end of the group avoids it.

In a few shapes RDF4J itself departs from the SPARQL spec. RamaSail leaves these `EXISTS` and `MINUS` shapes to RDF4J too, so the answer is RDF4J's, inside and outside a transaction. The rest of the query is not checked this way: where a Rama plan already follows the spec and RDF4J does not (an `OPTIONAL` over a subquery, for example), a query now gets the same answer with an `EXISTS` or `MINUS` added as without one.

- `MINUS` when a pattern after it, or outside its group, binds a variable its right side uses (`{ ?s :p ?o MINUS { ?s :q ?z } ?x :r ?z }`); `MINUS` with nothing before it in its group; and, when joined with other patterns, `MINUS` whose sides share no variable.
- `EXISTS` with `sameTerm`, or `=` with an IRI, on a variable only the outer row binds (`FILTER NOT EXISTS { ?c :r 3 FILTER(?b = :x) }`), or with a one-row `VALUES` of an outer variable.
- `EXISTS` in a nested group that uses a variable bound only outside that group, or on a variable that one of the joined patterns may leave unbound (`VALUES` with `UNDEF`, `OPTIONAL`, `UNION`).

**A triple stored in several graphs** matches a pattern outside `GRAPH` once per graph that holds
it, as in RDF4J's MemoryStore and NativeStore: with `:a :p :b` in the default graph and in `:g`,
`SELECT * { ?s :p ?o }` returns two rows and `COUNT(*)` counts 2. The SPARQL spec defines the default
graph as the merge of the graphs, a set, which would give one row; RamaSail follows RDF4J so results do
not change when an application moves between RDF4J stores, and so the Rama path and RDF4J's own
evaluation (used for fallback operators and transactions with pending changes) agree. Use `DISTINCT`
for set semantics. `GRAPH ?g { ... }` is unaffected: it returns one row per graph either way.

**A `FILTER` written before an `OPTIONAL`** applies, as RDF4J parses it, only to the part of the group up
to that `OPTIONAL`, where the SPARQL spec applies a group's filters to the whole group. In
`SELECT * { FILTER(BOUND(?c)) OPTIONAL { ... } ?d :city ?c }` the filter runs before `?c` is bound and
RDF4J returns no rows; RamaSail does the same. When the rest of the group is `VALUES`, RDF4J usually
evaluates the `VALUES` table first, so the filter does see its variables, and RamaSail follows that:
`{ FILTER(isIRI(?a)) OPTIONAL { ... } VALUES ?a { ... } }` keeps the `VALUES` rows that pass. (RDF4J
stores whose statistics rank a pattern of the group below the `VALUES` table can still return no rows
here.) Write the `FILTER` after the `OPTIONAL` to have it apply to the whole group in every store.

REPL verification showed that basic nested `SELECT` subqueries can compile into Rama plans and run server-side, so subquery support is at least partial and should not be described as fallback-only.

### W3C RDF 1.2 and SPARQL 1.2 Conformance

The project includes vendored copies of the W3C [rdf-tests](https://github.com/w3c/rdf-tests) suites
for SPARQL 1.2 and the RDF 1.2 formats (`test/resources/w3c/`, source commit in
`test/resources/w3c/SOURCE.md`). Every test runs through the store: the data is loaded into RamaSail
and the query runs there, or, for the format suites, the parsed input is stored and read back.

| Suites | Tests | Pass | Expected failures |
|--------|-------|------|-------------------|
| SPARQL 1.2: triple terms (evaluation, syntax), codepoint escapes, expressions, grouping, language direction, version, syntax | 271 | 260 | 11 |
| RDF 1.2: Turtle, TriG, N-Triples, N-Quads (syntax, evaluation, C14N), RDF/XML | 351 | 328 | 23 |

Expected failures are listed by test id with their reason in `sparql12_test.clj` and `rdf12_test.clj`;
the run fails if one of them passes. Their causes:

| Cause | Tests |
|-------|-------|
| RDF4J 6.1's parsers: invalid language tags, surrogates, escapes or `@base` accepted, two valid codepoint escapes rejected, two RDF/XML annotations read differently (RDF4J's MemoryStore fails the same tests) | 30 |
| Numeric literals stored in canonical form (Known Limitations): `"001"^^xsd:integer` groups with `"1"`, `1.0` reads back as `1` | 3 |
| Language tags matched case-sensitively in graph patterns (Known Limitations) | 1 |

Not included: the RDF 1.2 semantics (entailment) suites.

### W3C SPARQL 1.1 Property Path Conformance

The project includes a vendored copy of the W3C [property-path](https://github.com/w3c/rdf-tests/tree/main/sparql/sparql11/property-path) test suite (33 tests) in `test/resources/w3c/sparql11/property-path/`, run like the suites above.

| Result | Count | Details |
|--------|-------|---------|
| **Pass** | 32 | Sequence, alternative, inverse, transitive (`+`/`*`), zero-or-one (`?`), cycles, diamonds, negated property sets, operator precedence, paths inside `GRAPH` |
| **Expected failure** | 1 | `pp37` (nested star `(*)*`) |

### Observability

Prometheus metrics are exposed at `/metrics` when running the SPARQL endpoint:

- `ramasail_query_latency_seconds` — query execution latency histogram
- `ramasail_queries_total` — query count by status (success, timeout, error, fallback)
- `ramasail_active_connections` — active SAIL connections gauge
- `ramasail_query_result_size` — result size summary (p50, p90, p99)
- `ramasail_transactions_total` — transaction count by status
- `ramasail_transaction_ops_total` — triple operations by type (add, del)

A `/health` endpoint is also available for liveness checks.

## Benchmarking

### BSBM Benchmark Suite

The project includes a [Berlin SPARQL Benchmark (BSBM)](https://dblp.org/rec/journals/ijswis/BizerS09.html)-compatible benchmark suite with synthetic data generation. Implements 9 of 12 original BSBM SELECT queries (Q1–Q5, Q7, Q8, Q10, Q11) plus 4 custom join-focused queries. Q6 (INSERT), Q9 (DESCRIBE), and Q12 (CONSTRUCT) are omitted as they test write/export operations rather than read performance. Benchmarks can run against an in-process cluster (IPC) for development or a real Rama cluster for production-like numbers.

### Generate Datasets

Datasets must be generated before running benchmarks:

```bash
lein with-profile +dev run -m clojure.main -e "
(require '[rama-sail.bench.bsbm.infra.data-generator :refer [generate-standard-datasets!]])
(generate-standard-datasets!)
"
```

This creates three datasets in `test/resources/bsbm/`:

| File | Products | Triples |
|------|----------|---------|
| `dataset_100.nt` | 100 | ~6K |
| `dataset_500.nt` | 500 | ~30K |
| `dataset_1000.nt` | 1,000 | ~59K |

### IPC Benchmarks (No Cluster Required)

```bash
lein test :only rama-sail.bench.bsbm.bsbm-bench/test-bsbm-small
```

### Cluster Benchmarks

#### 1. Set up a local single-node Rama cluster

```bash
cd $RAMA_HOME

# Start ZooKeeper, conductor, and supervisor (each in background)
./rama devZookeeper &
sleep 5
./rama conductor &
sleep 10
./rama supervisor &
sleep 10

# Verify cluster is ready
./rama conductorReady        # should print: true
./rama numSupervisors        # should print: 1
```

#### 2. Build and deploy the module

```bash
# From the project directory
lein uberjar

# From the Rama installation directory
cd $RAMA_HOME
./rama deploy --action launch \
  --jar /path/to/rama-sail-graph/target/rama-sail-graph-0.2.0-SNAPSHOT-standalone.jar \
  --module "rama-sail.core/RdfStorageModule" \
  --tasks 4 --threads 2 --workers 1

# Verify module is running
./rama moduleStatus "rama-sail.core/RdfStorageModule"
```

#### 3. Run benchmarks

```bash
# From the project directory

# Load data + run all queries including joins
lein run -m rama-sail.bench.cluster.cluster-bench :host localhost :load true :joins true

# Re-run without reloading data
lein run -m rama-sail.bench.cluster.cluster-bench :host localhost :joins true

# Joins only
lein run -m rama-sail.bench.cluster.cluster-bench :host localhost :joins-only true

# Custom dataset and iteration count
lein run -m rama-sail.bench.cluster.cluster-bench \
  :host localhost \
  :dataset test/resources/bsbm/dataset_1000.nt \
  :load true \
  :iterations 100 \
  :joins true
```

### Benchmark Queries

The suite includes 9 BSBM queries and 4 join-focused queries:

| Query | Description | Operators |
|-------|-------------|-----------|
| Q1 | Find products by type and features | BGP, JOIN, FILTER |
| Q2 | Retrieve product information | BGP, LEFT JOIN, UNION |
| Q3 | Products with features and numeric constraints | BGP, JOIN, FILTER |
| Q4 | Products matching two feature sets | BGP, UNION, FILTER |
| Q5 | Similar products | BGP, JOIN, FILTER |
| Q7 | Product reviews with reviewer details | BGP, JOIN, ORDER BY |
| Q8 | Recent reviews for a product | BGP, JOIN, ORDER BY, LIMIT |
| Q10 | Cheap offers with fast delivery | BGP, JOIN, FILTER, ORDER BY |
| Q11 | Offer details with union patterns | BGP, UNION |
| QJ1 | 3-way join: products → producers → offers → vendors | Multi-way JOIN |
| QJ2 | Star join: products with features and properties | Star JOIN |
| QJ3 | Chain join: reviews → reviewers → products → producers | Chain JOIN |
| QJ4 | Self-join: product pairs from same producer | Self JOIN |

### Reference Results

These benchmark results were recorded on this development machine:

- Host: MacBook Pro
- Chip: Apple M5
- CPU: 10 cores (4 performance, 6 efficiency)
- Memory: 24 GB
- OS: macOS 27.0
- Runtime/config: Rama 1.10.0, single-node cluster, 6 GB client heap, 4 tasks, 2 threads, 1 worker
- Benchmark settings: 50 iterations, 5 warmup
- Method: each dataset is loaded into a fresh deployment with `rama-sail.bulk` (`:commit-ops-per-microbatch 30000`) and the loader waits until indexing has finished. The first run is discarded as warm-up, and each table is the run with the median query mix time out of 3 further runs
- Recorded Dec 2, 2026; the per-triple load rows below on Nov 12, 2026 (Rama 1.9.0)
- Loading: 59,328 triples in 9.2 seconds (about 6,400 triples/sec); the 1M load is measured separately below

Q8 and Q10 return 0 rows on these generated datasets and Q1 almost always does, so their timings measure empty queries.

#### 6K Triples (100 products)

| Query | p50 (ms) | p95 (ms) | p99 (ms) | mean (ms) | Avg Results |
|-------|----------|----------|----------|-----------|-------------|
| Q1 | 3.14 | 5.04 | 6.51 | 3.34 | 0.0 |
| Q2 | 6.12 | 7.45 | 20.76 | 6.55 | 3.0 |
| Q3 | 2.88 | 6.42 | 84.32 | 4.73 | 1.2 |
| Q4 | 2.66 | 4.09 | 103.30 | 6.77 | 1.0 |
| Q5 | 6.65 | 84.89 | 114.83 | 14.00 | 3.2 |
| Q7 | 2.63 | 9.60 | 104.22 | 5.07 | 7.0 |
| Q8 | 2.14 | 6.69 | 102.45 | 5.08 | 0.0 |
| Q10 | 2.30 | 4.47 | 104.45 | 6.48 | 0.0 |
| Q11 | 1.19 | 1.55 | 1.78 | 1.23 | 5.0 |
| QJ1 | 13.89 | 29.95 | 33.12 | 15.74 | 100.0 |
| QJ2 | 2.34 | 3.15 | 17.12 | 2.69 | 12.0 |
| QJ3 | 13.42 | 32.05 | 35.16 | 15.60 | 100.0 |
| QJ4 | 4.35 | 5.43 | 46.63 | 5.30 | 100.0 |

Query mix: 93 ms.

#### 59K Triples (1,000 products)

| Query | p50 (ms) | p95 (ms) | p99 (ms) | mean (ms) | Avg Results |
|-------|----------|----------|----------|-----------|-------------|
| Q1 | 5.08 | 104.88 | 107.38 | 11.87 | 0.0 |
| Q2 | 7.95 | 54.16 | 112.88 | 13.87 | 3.2 |
| Q3 | 4.97 | 7.01 | 22.05 | 5.36 | 5.1 |
| Q4 | 3.63 | 4.11 | 4.19 | 3.69 | 1.0 |
| Q5 | 10.70 | 109.37 | 111.08 | 18.48 | 4.9 |
| Q7 | 3.18 | 4.12 | 4.70 | 3.27 | 6.8 |
| Q8 | 2.06 | 4.32 | 37.42 | 3.29 | 0.0 |
| Q10 | 2.39 | 3.11 | 103.42 | 4.46 | 0.0 |
| Q11 | 0.93 | 1.06 | 59.99 | 2.12 | 5.0 |
| QJ1 | 18.42 | 55.61 | 79.77 | 22.89 | 100.0 |
| QJ2 | 3.85 | 4.20 | 4.24 | 3.87 | 40.1 |
| QJ3 | 15.21 | 27.97 | 50.64 | 17.12 | 100.0 |
| QJ4 | 6.51 | 38.09 | 110.15 | 10.00 | 100.0 |

Query mix: 120 ms.

#### 1M Triples (17,000 products)

Dataset generated with `:num-products 17000`.

| Query | p50 (ms) | p95 (ms) | p99 (ms) | mean (ms) | Avg Results |
|-------|----------|----------|----------|-----------|-------------|
| Q1 | 5.35 | 7.77 | 8.65 | 5.60 | 0.0 |
| Q2 | 6.67 | 12.96 | 53.74 | 7.99 | 3.3 |
| Q3 | 8.49 | 75.93 | 140.81 | 16.03 | 10.0 |
| Q4 | 5.43 | 5.91 | 105.93 | 7.41 | 0.6 |
| Q5 | 15.97 | 40.37 | 118.44 | 18.81 | 5.0 |
| Q7 | 5.26 | 8.21 | 42.44 | 6.19 | 15.0 |
| Q8 | 2.16 | 102.18 | 103.83 | 8.75 | 0.0 |
| Q10 | 4.59 | 42.47 | 105.40 | 8.19 | 0.0 |
| Q11 | 1.02 | 75.68 | 101.79 | 6.57 | 5.0 |
| QJ1 | 17.50 | 117.89 | 202.07 | 29.22 | 100.0 |
| QJ2 | 8.12 | 9.53 | 73.25 | 9.56 | 50.0 |
| QJ3 | 18.19 | 28.82 | 75.50 | 20.48 | 100.0 |
| QJ4 | 7.15 | 16.02 | 65.28 | 9.11 | 100.0 |

Query mix: 154 ms.

#### Scaling: p50 Comparison (6K → 59K → 1M)

| Query | 6K p50 | 59K p50 | 1M p50 | 6K → 1M |
|-------|--------|---------|--------|---------|
| Q1 | 3.1 | 5.1 | 5.3 | 1.7x |
| Q2 | 6.1 | 8.0 | 6.7 | 1.1x |
| Q3 | 2.9 | 5.0 | 8.5 | 2.9x |
| Q4 | 2.7 | 3.6 | 5.4 | 2.0x |
| Q5 | 6.7 | 10.7 | 16.0 | 2.4x |
| Q7 | 2.6 | 3.2 | 5.3 | 2.0x |
| Q8 | 2.1 | 2.1 | 2.2 | 1.0x |
| Q10 | 2.3 | 2.4 | 4.6 | 2.0x |
| Q11 | 1.2 | 0.9 | 1.0 | 0.9x |
| QJ1 | 13.9 | 18.4 | 17.5 | 1.3x |
| QJ2 | 2.3 | 3.9 | 8.1 | 3.5x |
| QJ3 | 13.4 | 15.2 | 18.2 | 1.4x |
| QJ4 | 4.3 | 6.5 | 7.2 | 1.6x |

For 167 times more data the query mix grows from 93 ms to 154 ms, and no query's p50 grows more than 3.5x. `ORDER BY ... LIMIT` and `DISTINCT ... LIMIT` over a large intermediate result still compute every row; none of these 13 queries is slow for that reason at this size.

#### Before Limited Scans and Lookups Instead of Scans

Earlier versions read a whole property where a few lookups or a short scan would do, so seven of the queries grew with the data: the query mix was 225 ms at 59K triples and 2.4 s at 1M. Measured on one loaded 1M store with the module updated in place, runs alternated before, after, after, before (median p50 in ms, two runs per variant):

| Query | Before | After | Speedup |
|-------|--------|-------|---------|
| Q1 | 181.4 | 7.5 | 24x |
| Q2 | 10.4 | 11.4 | - |
| Q3 | 8.8 | 7.6 | - |
| Q4 | 317.3 | 8.1 | 39x |
| Q5 | 421.1 | 18.7 | 23x |
| Q7 | 8.6 | 8.1 | - |
| Q8 | 3.5 | 2.9 | - |
| Q10 | 535.4 | 5.8 | 92x |
| Q11 | 1.9 | 1.2 | - |
| QJ1 | 441.0 | 20.6 | 21x |
| QJ2 | 11.0 | 9.3 | - |
| QJ3 | 571.4 | 20.9 | 27x |
| QJ4 | 127.2 | 6.2 | 21x |

Query mix: 2.6-2.9 s before, 0.16-0.20 s after.

**Loading 1,005,547 triples:**

| Path | Time | Rate |
|------|------|------|
| Per-triple depot appends, Rama's default microbatch options (Nov 12) | 1,899 s | 530/s |
| Per-triple depot appends, module launch options (Nov 12) | 825 s | 1,218/s |
| `rama-sail.bulk/load-file!` with `:commit-ops-per-microbatch 30000`, module launch options | 116 s | 8,700/s |
| The same with `:commit-ops-per-microbatch 60000` (live heap peak 3.6 of the worker's 4 GB) | 91 s | 11,000/s |

On-disk size after the bulk load: 1.8 GB. See [Bulk Loading](#bulk-loading) for what the options are. For scale: dedicated offline bulk loaders of mature single-machine stores report 100,000 to over 1,000,000 triples per second on server hardware; this is an online, replicated write path measured on a laptop.

### Query Optimizations

The following optimizations are applied automatically during query planning:

- **LIMIT pushdown with limited scans**: Applies LIMIT inside BGPs and self-joins, passing through PROJECT and BIND, where truncating cannot change the result. A limited BGP reads the index in key order and stops after about as many quads as it needs, instead of reading every match. A LIMIT over a chain of property lookups (or a self-join followed by lookups) first tries reading a small multiple of the rows it needs from the driving pattern and falls back to the full plan if that yields too few rows, so results stay exact. Plans with ORDER BY or DISTINCT still compute every row
- **Adaptive filter selectivity**: Estimates filter selectivity by operator type (equality=0.05, range=0.3, inequality=0.8) instead of a flat 0.3, improving join ordering decisions
- **AND decomposition**: Splits compound AND filters into independent conjuncts that can be pushed separately to each join side
- **Selinger-style join ordering**: Dynamic programming optimizer for multi-way join chains using predicate statistics
- **Self-join optimization**: Detects same-predicate joins with inequality filters and uses group-and-pair generation instead of Cartesian product
- **Colocated subject joins**: Exploits subject hash partitioning for partition-local joins
- **Batch property enrichment**: Replaces a hash join on a property with a batched lookup keyed by the other input's bindings, by subject or, when the other input binds the object, by object. It applies on either side of a join, when the input is no larger than the property, and to `OPTIONAL` property patterns with no filter. A filter on the property's values is applied after the lookup, so `?s :price ?p FILTER(?p < 100)` joined with a few subjects reads their prices instead of scanning every price
- **Keyed semi-joins**: The right side of `EXISTS`, `NOT EXISTS` or `MINUS` is looked up by key when the left side has few rows (in one batch for joined property patterns, otherwise one parallel sub-query per key), and scanned once otherwise. The choice is made while the query runs, from the actual number of left rows. A filter `?v = <iri>` on the left side becomes a point lookup
- **Materialized type views**: Pre-computed indices for `rdf:type` pattern lookups

## Known Limitations

- **Query fallback**: Some unsupported SPARQL operators (including some shapes of `EXISTS` and `MINUS`) fall back to RDF4J's local evaluation strategy, which may not scale for large datasets; `:fallback :error` makes such queries throw instead. `SERVICE` is explicitly unsupported
- **`EXISTS` over many rows with an unselective pattern**: with more than 5,000 different keys on the left, a right side that is not a join of property patterns (for example `FILTER NOT EXISTS { ?x ?any ?s }`) is read whole: with a variable predicate, that is every triple in the store
- **Triple terms with variables are filtered, not indexed**: a constant triple term is an index lookup, but `<< ?s :p ?o >>` reads every triple term in that position (every `rdf:reifies` statement, or every object of the pattern) and filters by its parts, unless another pattern in the query is more selective
- **Numeric and boolean literals are stored in canonical form**: `"1.0"^^xsd:decimal` reads back as `"1"^^xsd:decimal`, `"1e0"^^xsd:double` as `"1.0"^^xsd:double`, `"TRUE"^^xsd:boolean` as `"true"^^xsd:boolean`. The value is kept, the lexical form is not, so equal values match each other in queries, but a graph read back is not always identical to the one loaded
- **Language tags match case-sensitively in graph patterns**: a pattern with `"abc"@EN` does not find a stored `"abc"@en` (RDF treats the two as the same literal). Filters with `=` and `LANGMATCHES` compare tags case-insensitively. The bulk loader stores tags as written
- **`ORDER BY ... LIMIT` and `DISTINCT ... LIMIT`**: Over a large intermediate result these compute every row before the limit applies; there is no distributed top-N yet
- **Query timeout**: Cancellation is best-effort; Rama cluster queries may continue after client timeout
- **SPARQL endpoint**: Read-only by default; SPARQL UPDATE must be enabled explicitly and can require a Bearer token. There is no TLS or per-client rate limiting, and results are buffered in memory, so put it behind a reverse proxy outside development
- **JSON-LD**:
  - **Language tags are lowercased** when JSON-LD is read or written (`"hi"@en-GB` becomes `"hi"@en-gb`), so with the case-sensitive patterns above, write the tag in lowercase in a query over JSON-LD data.
  - **No triple terms**: JSON-LD has no syntax for them, so a result or graph that holds one is `406` as JSON-LD; ask for Turtle or N-Triples.
  - **Remote contexts**: a remote `@context` loads only if it is on RDF4J's list of well-known contexts (schema.org, W3C vocabularies, FOAF, ActivityStreams). It is then fetched over the network once and cached. Any other URL, and any `file:` path, is a `400`; put the context inline instead. RDF4J's `JSONLDSettings` (`WHITELIST`, `SECURE_MODE`) document the list, which can also be set with system properties.
  - **Whole documents**: the parser reads a document whole, which is why `--max-body` applies to JSON-LD Graph Store bodies; `bulk/load-file!` reads a `.jsonld` file whole too.
- **Graph Store GET** reads the whole graph in one query, within the query timeout (60 s by default), and buffers it in memory: it suits graphs of modest size, not exporting a large store. A write waits for the indexer, about two microbatches, before it responds

## License

Copyright (c) 2025-2026 Shtanglitza. Licensed under the Apache License 2.0.
See `LICENSE`, `NOTICE`, and `COPYRIGHT.md`.

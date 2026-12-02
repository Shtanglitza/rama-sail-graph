#!/usr/bin/env python3
"""Read-your-own-writes stress test against the SPARQL server on a Rama cluster.

Every write is followed at once by reads that must see it, through three
indexes partitioned by different keys (by subject: $$spoc on the subject's
task, by predicate and object: $$posc on the predicate's, all of a graph:
$$cspo on the graph's), so the reads land on other tasks than the write's
commit-log task. Subjects, objects
and graphs are new every round, so each round's quads spread over all tasks.
Writes: SPARQL UPDATE (INSERT DATA, DELETE DATA, DELETE/INSERT WHERE, CLEAR),
which waits for visibility with --sync-commits, and Graph Store PUT, POST and
DELETE, which always wait. --big N adds, every 5th round, an UPDATE and a
Graph Store POST of N triples (over 10,000 they are applied over several
microbatches) and a CLEAR of the large graph (cleared in slices).

How it was run against docker-compose.two-workers.yml (README, "Docker"):

  docker/ryow-stress.py TOKEN --threads 1 --rounds 20
  docker/ryow-stress.py TOKEN --threads 8 --rounds 10
  docker/ryow-stress.py TOKEN --threads 4 --rounds 5 --big 12000
  # control: with SPARQL_SYNC_COMMITS=false, reads must miss
  docker/ryow-stress.py TOKEN --threads 1 --rounds 10 --updates-only

Exit 0 when every read saw its write and every write said X-Rama-Visible: true.
Python 3 standard library only. Writes stay in the store under
http://ex.org/ryow/<tag>/ (the Graph Store graphs are deleted).
"""
import argparse, json, statistics, sys, threading, time, urllib.parse, urllib.request, urllib.error
from concurrent.futures import ThreadPoolExecutor

ap = argparse.ArgumentParser()
ap.add_argument("token")
ap.add_argument("--url", default="http://127.0.0.1:7200")
ap.add_argument("--threads", type=int, default=8)
ap.add_argument("--rounds", type=int, default=20)
ap.add_argument("--k", type=int, default=8, help="triples per small write")
ap.add_argument("--big", type=int, default=0, help="triples in a large UPDATE / Graph Store POST every 5th round (0: none)")
ap.add_argument("--updates-only", action="store_true", help="SPARQL UPDATE only (the negative control without --sync-commits)")
ap.add_argument("--tag", default=str(int(time.time())))
a = ap.parse_args()

EX = "http://ex.org/ryow/" + a.tag + "/"
lock = threading.Lock()
tl = threading.local()  # the thread's last write: (kind, X-Rama-Visible)
stats = {"writes": 0, "reads": 0, "misses": [], "not_visible": [], "errors": [], "lat": {}}


def rec_lat(kind, secs):
    with lock:
        stats["lat"].setdefault(kind, []).append(secs)


def http(method, path, body=None, ctype=None, accept=None, auth=False):
    req = urllib.request.Request(a.url + path, data=body.encode() if isinstance(body, str) else body, method=method)
    if ctype: req.add_header("Content-Type", ctype)
    if accept: req.add_header("Accept", accept)
    if auth: req.add_header("Authorization", "Bearer " + a.token)
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.status, dict(r.headers), r.read().decode(), time.monotonic() - t0
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read().decode(), time.monotonic() - t0


def write(kind, method, path, body, ctype, ok=(200, 201, 204)):
    st, hd, txt, secs = http(method, path, body, ctype, auth=True)
    rec_lat(kind, secs)
    with lock:
        stats["writes"] += 1
        if st not in ok:
            stats["errors"].append(f"{kind}: HTTP {st} {txt[:200]}")
        vis = {k.lower(): v for k, v in hd.items()}.get("x-rama-visible")
        tl.last = (kind, vis)
        if vis != "true" and not a.updates_only:
            stats["not_visible"].append(f"{kind}: X-Rama-Visible={vis}")


def update(kind, q):
    write(kind, "POST", "/sparql", q, "application/sparql-update")


def query(q):
    st, _, txt, _ = http("GET", "/sparql?" + urllib.parse.urlencode({"query": q}),
                         accept="application/sparql-results+json")
    if st != 200:
        raise RuntimeError(f"query HTTP {st}: {txt[:200]}")
    return json.loads(txt)


def count(where):
    b = query(f"SELECT (COUNT(*) AS ?n) WHERE {{ {where} }}")["results"]["bindings"]
    return int(b[0]["n"]["value"])


def ask(where):
    return query(f"ASK {{ {where} }}")["boolean"]


def expect(what, got, want):
    with lock:
        stats["reads"] += 1
        if got != want:
            kind, vis = getattr(tl, "last", (None, None))
            stats["misses"].append(f"{what}: got {got}, want {want} (after {kind}, X-Rama-Visible={vis})")


def quads(t, r, n, tag="s"):
    return [(f"<{EX}{tag}/{t}/{r}/{i}>", f"<{EX}p{(r + i) % 5}>", f'"o-{tag}-{t}-{r}-{i}"') for i in range(n)]


def nt(qs):
    return "\n".join(f"{s} {p} {o} ." for s, p, o in qs) + "\n"


def check_quads(what, g, qs):
    expect(f"{what} count in graph", count(f"GRAPH {g} {{ ?s ?p ?o }}"), len(qs))
    s, p, o = qs[len(qs) // 2]
    expect(f"{what} by subject", count(f"GRAPH {g} {{ {s} ?p ?o }}"), 1)
    expect(f"{what} by predicate+object", ask(f"GRAPH {g} {{ ?s {p} {o} }}"), True)


def one_round(t, r):
    g = f"<{EX}g/{t}/{r}>"
    qs = quads(t, r, a.k)
    # INSERT DATA, read back through three indexes
    update("update-insert", f"INSERT DATA {{ GRAPH {g} {{ {nt(qs)} }} }}")
    check_quads("insert", g, qs)
    # DELETE DATA of one triple
    s, p, o = qs[0]
    update("update-delete", f"DELETE DATA {{ GRAPH {g} {{ {s} {p} {o} }} }}")
    expect("delete gone", ask(f"GRAPH {g} {{ {s} {p} {o} }}"), False)
    expect("delete count", count(f"GRAPH {g} {{ ?s ?p ?o }}"), a.k - 1)
    # DELETE/INSERT WHERE: move the rest to another graph (reads before writing)
    g2 = f"<{EX}g2/{t}/{r}>"
    update("update-move", f"DELETE {{ GRAPH {g} {{ ?s ?p ?o }} }} INSERT {{ GRAPH {g2} {{ ?s ?p ?o }} }} "
                          f"WHERE {{ GRAPH {g} {{ ?s ?p ?o }} }}")
    expect("move source empty", count(f"GRAPH {g} {{ ?s ?p ?o }}"), 0)
    check_quads("move target", g2, qs[1:])
    if a.big and r % 5 == 4:
        gb = f"<{EX}big/{t}/{r}>"
        bq = quads(t, r, a.big, "b")
        update("update-big", f"INSERT DATA {{ GRAPH {gb} {{ {nt(bq)} }} }}")
        check_quads("big insert", gb, bq)
        update("update-clear", f"CLEAR GRAPH {gb}")
        expect("clear count", count(f"GRAPH {gb} {{ ?s ?p ?o }}"), 0)
    if a.updates_only:
        return
    # Graph Store: PUT, POST, PUT (replace), DELETE
    gs = f"{EX}gsp/{t}/{r}"
    path = "/data?" + urllib.parse.urlencode({"graph": gs})
    q1, q2 = quads(t, r, a.k, "p"), quads(t, r, a.k, "q")
    write("gsp-put", "PUT", path, nt(q1), "text/turtle")
    check_quads("gsp put", f"<{gs}>", q1)
    post = quads(t, r, a.big, "pb") if (a.big and r % 5 == 2) else q2
    write("gsp-post-big" if post is not q2 else "gsp-post", "POST", path, nt(post), "text/turtle")
    check_quads("gsp post", f"<{gs}>", q1 + post)
    write("gsp-put-replace", "PUT", path, nt(q2), "text/turtle")
    check_quads("gsp replace", f"<{gs}>", q2)
    expect("gsp replace dropped old", ask(f"GRAPH <{gs}> {{ {q1[0][0]} ?p ?o }}"), False)
    write("gsp-delete", "DELETE", path, None, None)
    expect("gsp delete count", count(f"GRAPH <{gs}> {{ ?s ?p ?o }}"), 0)


def worker(t):
    for r in range(a.rounds):
        try:
            one_round(t, r)
        except Exception as e:  # noqa: BLE001
            with lock:
                stats["errors"].append(f"thread {t} round {r}: {e!r}")


t0 = time.monotonic()
with ThreadPoolExecutor(a.threads) as ex:
    list(ex.map(worker, range(a.threads)))
el = time.monotonic() - t0

print(f"tag={a.tag} threads={a.threads} rounds={a.rounds} big={a.big} updates_only={a.updates_only} "
      f"elapsed={el:.1f}s")
print(f"writes={stats['writes']} reads_checked={stats['reads']} misses={len(stats['misses'])} "
      f"not_visible={len(stats['not_visible'])} errors={len(stats['errors'])}")
for kind, xs in sorted(stats["lat"].items()):
    xs = sorted(xs)
    print(f"  {kind:16s} n={len(xs):4d} p50={statistics.median(xs):.3f}s "
          f"p95={xs[int(0.95 * (len(xs) - 1))]:.3f}s max={xs[-1]:.3f}s")
for name in ("misses", "not_visible", "errors"):
    for m in stats[name][:15]:
        print(f"  {name}: {m}")
sys.exit(0 if not (stats["misses"] or stats["not_visible"] or stats["errors"]) else 1)

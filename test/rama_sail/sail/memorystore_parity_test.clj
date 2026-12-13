(ns rama-sail.sail.memorystore-parity-test
  "Differential tests: the same SPARQL over the same data must return the same
   solutions from the Rama SAIL and from RDF4J's reference MemoryStore.

   Unlike the optimizer-equivalence suite (raw vs optimized plan, both on Rama),
   this catches bugs present in BOTH Rama plans, with an independent oracle for
   the expected answer. Cases are the Phase 6 wrong-results regressions
   (W1-W3, W7, self-join ordering over blank nodes) plus general shapes.

   Result bags are compared as frequencies of {var -> N-Triples-ish string};
   queries with ORDER BY on a total key are also compared in order."
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [com.rpl.rama :as rama]
            [com.rpl.rama.test :as rtest]
            [rama-sail.core :refer [RdfStorageModule]]
            [rama-sail.metrics :as metrics]
            [rama-sail.sail.adapter :as rsail]
            [rama-sail.sail.optimization :as opt])
  (:import (io.prometheus.client Counter$Child)
           (java.io StringReader)
           (org.eclipse.rdf4j.model Resource)
           (org.eclipse.rdf4j.model.impl SimpleValueFactory)
           (org.eclipse.rdf4j.query QueryEvaluationException)
           (org.eclipse.rdf4j.repository.sail SailRepository)
           (org.eclipse.rdf4j.rio Rio RDFFormat)
           (org.eclipse.rdf4j.sail.memory MemoryStore)))

(def ^:private sparse-join-data
  "Two predicates of 63 triples whose subjects overlap on only 3 rows, and those
   sort last: the driver of a LIMIT query must read past many unmatched rows."
  (apply str
         (concat
          (for [p ["lp" "lq"] i (range 60)]
            (format "<http://ex/%s/s%02d> <http://ex/%s> \"v%02d\" .\n" p i p i))
          (for [p ["lp" "lq"] i (range 3)]
            (format "<http://ex/both/s%d> <http://ex/%s> \"zzz\" .\n" i p)))))

(def ^:private data
  "Small default-graph dataset (N-Triples) covering the regression shapes;
   named-graph statements are added in `build-model`."
  (str sparse-join-data "<http://ex/alice> <http://ex/name> \"Alice\" .
<http://ex/bob> <http://ex/name> \"Bob\" .
<http://ex/carol> <http://ex/name> \"Carol\" .
<http://ex/dave> <http://ex/name> \"Dave\" .
<http://ex/alice> <http://ex/city> \"NYC\" .
<http://ex/bob> <http://ex/city> \"NYC\" .
<http://ex/carol> <http://ex/city> \"LA\" .
<http://ex/dave> <http://ex/age> \"19\"^^<http://www.w3.org/2001/XMLSchema#integer> .
<http://ex/carol> <http://ex/age> \"41\"^^<http://www.w3.org/2001/XMLSchema#integer> .
<http://ex/alice> <http://ex/age> \"30\"^^<http://www.w3.org/2001/XMLSchema#integer> .
<http://ex/carol> <http://ex/w7p> <http://ex/v> .
<http://ex/dave> <http://ex/w7alt> <http://ex/v1> .
<http://ex/dave> <http://ex/w7p> <http://ex/v2> .
<http://ex/v> <http://ex/w7q> <http://ex/w1> .
_:b1 <http://ex/w7c> \"X\" .
_:b2 <http://ex/w7c> \"X\" .
<http://ex/i1> <http://ex/w7c> \"X\" .
<http://ex/i2> <http://ex/w7c> \"X\" .
<http://ex/item10> <http://ex/label> \"New York\" .
<http://ex/item1> <http://ex/label> \"New\" .
<http://ex/item2> <http://ex/label> \"a\\\"b\" .
<http://ex/item3> <http://ex/label> \"line1\\nline2\" .
<http://ex/item4> <http://ex/label> \"x9\" .
<http://ex/item5> <http://ex/label> \"caf\u00e9\"@fr .
<http://ex/item1> <http://ex/when> \"2008-06-21T05:00:00+02:00\"^^<http://www.w3.org/2001/XMLSchema#dateTime> .
<http://ex/item2> <http://ex/when> \"2008-06-20T23:00:00-05:00\"^^<http://www.w3.org/2001/XMLSchema#dateTime> .
<http://ex/item3> <http://ex/when> \"2008-06-22T00:00:00Z\"^^<http://www.w3.org/2001/XMLSchema#dateTime> .
<http://ex/alice> <http://ex/nick> \"Al\" .
<http://ex/alice> <http://ex/nick> \"Ali\" .
<http://ex/bob> <http://ex/nick> \"Bobby\" .
<http://ex/d1> <http://ex/dbl> \"1.5\"^^<http://www.w3.org/2001/XMLSchema#double> .
<http://ex/d2> <http://ex/dbl> \"2.5\"^^<http://www.w3.org/2001/XMLSchema#double> .
<http://ex/m1> <http://ex/mixv> \"1\"^^<http://www.w3.org/2001/XMLSchema#integer> .
<http://ex/m2> <http://ex/mixv> \"a\" .
<http://ex/z1> <http://ex/zero> \"-0.0\"^^<http://www.w3.org/2001/XMLSchema#double> .
<http://ex/z2> <http://ex/zero> \"0.0\"^^<http://www.w3.org/2001/XMLSchema#double> .
<http://ex/z3> <http://ex/zero> \"0\"^^<http://www.w3.org/2001/XMLSchema#integer> .
<http://ex/t1> <http://ex/txt> \"a.b\" .
<http://ex/t2> <http://ex/txt> \"axb\" .
<http://ex/t3> <http://ex/txt> \"\u00c9COLE\" .
"))

(defn- build-model
  "Parse `data` and add the named-graph statements: two in <http://ex/g>, and
   :a :p1 :b / :c / :d in <http://ex/ng1> / <ng2> / <ng3> (the W3C pp35 shape).
   (Named-graph quads are built here rather than parsed from N-Quads.)"
  []
  (let [model (Rio/parse (StringReader. data) "" RDFFormat/NTRIPLES (make-array Resource 0))
        vf (SimpleValueFactory/getInstance)
        iri #(.createIRI vf (str "http://ex/" %))
        g (iri "g")
        p (iri "inGraph")]
    (doseq [[s o] [["alice" "gv1"] ["bob" "gv2"]]]
      (.add model (iri s) p (.createLiteral vf ^String o) (into-array Resource [g])))
    (doseq [[o ng] [["b" "ng1"] ["c" "ng2"] ["d" "ng3"]]]
      (.add model (iri "a") (iri "p1") (iri o) (into-array Resource [(iri ng)])))
    model))

(def ^:private module-name (rama/get-module-name RdfStorageModule))

(defn- wait-mb!
  "Depot end-offset barrier (counts depot RECORDS; see test/CLAUDE.md)."
  [ipc]
  (let [depot (rama/foreign-depot ipc module-name "*triple-depot")
        n (:num-partitions (rama/foreign-object-info depot))
        total (reduce + (for [part (range n)]
                          (:end-offset (rama/foreign-depot-partition-info depot part))))]
    (rtest/wait-for-microbatch-processed-count ipc module-name "indexer" total)))

(def ^:dynamic *rama* nil)
(def ^:dynamic *mem* nil)
(def ^:dynamic *ipc* nil)

(defn- parity-fixture [f]
  (let [model (build-model)
        mem (doto (SailRepository. (MemoryStore.)) (.init))]
    (with-open [c (.getConnection mem)] (.add c model (make-array Resource 0)))
    (with-open [ipc (rtest/create-ipc)]
      (rtest/launch-module! ipc RdfStorageModule {:tasks 4 :threads 2})
      (let [rr (doto (SailRepository. (rsail/create-rama-sail ipc module-name))
                 (.init))]
        (try
          ;; The same Model object feeds both stores, so blank node ids match.
          (with-open [c (.getConnection rr)]
            (.begin c) (.add c model (make-array Resource 0)) (.commit c))
          (wait-mb! ipc)
          (binding [*rama* rr *mem* mem *ipc* ipc] (f))
          (finally (.shutDown rr) (.shutDown mem)))))))

(use-fixtures :once parity-fixture)

(defn- conn-rows [conn sparql]
  (with-open [it (.evaluate (.prepareTupleQuery conn sparql))]
    (mapv (fn [bs] (into {} (for [b bs] [(.getName b) (str (.getValue b))])))
          (iterator-seq it))))

(defn- rows [repo sparql]
  (with-open [c (.getConnection repo)]
    (conn-rows c sparql)))

(defn- fallback-rows
  "Rows of `sparql` read in a transaction that holds an unrelated pending add:
   RamaSail then evaluates the query with RDF4J (the fallback path)."
  [repo sparql]
  (with-open [c (.getConnection repo)]
    (.begin c)
    (try
      (let [z (.createIRI (SimpleValueFactory/getInstance) "http://ex/pending-zz")]
        (.add c z z z (make-array Resource 0))
        (conn-rows c sparql))
      (finally (.rollback c)))))

(defn- parity!
  "Assert Rama and MemoryStore agree on `sparql` (bag; also order when
   `ordered?`). Returns the MemoryStore rows."
  ([sparql] (parity! sparql false))
  ([sparql ordered?]
   (let [m (rows *mem* sparql)
         r (rows *rama* sparql)]
     (is (= (frequencies m) (frequencies r))
         (str "result bags differ for:\n" sparql "\n  memorystore: " (pr-str m) "\n  rama:        " (pr-str r)))
     (when ordered?
       (is (= m r) (str "result order differs for:\n" sparql)))
     m)))

(def ^:private P "PREFIX : <http://ex/> ")

(deftest test-w7-parity
  (testing "filter over OPTIONAL var bound by the other side (pushdown)"
    (is (= 1 (count (parity! (str P "SELECT ?s ?n ?x { ?s :name ?n OPTIONAL { ?s :w7alt ?x }
                                                       ?s :w7p ?x FILTER(?x != ?n) }"))))))
  (testing "OPTIONAL-bound var vs property lookup (batch-enrich)"
    (is (= 1 (count (parity! (str P "SELECT ?s ?n ?o { ?s :name ?n OPTIONAL { ?s :w7alt ?o }
                                                       ?s :w7p ?o }"))))))
  (testing "self-join filter outside a projecting subquery"
    (is (empty? (parity! (str P "SELECT * { { SELECT ?o { ?a :city ?o . ?b :city ?o } }
                                           FILTER(?a != ?b) }")))))
  (testing "OPTIONAL var used by a later triple (unbound -> joins with all)"
    (parity! (str P "SELECT ?s ?x ?o { ?s :name ?n OPTIONAL { ?s :w7alt ?x } ?x :w7q ?o }"))))

(deftest test-filter-before-optional-scope
  ;; RDF4J's parser applies a FILTER written before an OPTIONAL to the part of
  ;; the group up to that OPTIONAL only. RamaSail follows RDF4J's evaluation of
  ;; that algebra (README, "RDF4J SAIL Compliance").
  (let [q-values #(str P "SELECT * { FILTER(isIRI(?a)) OPTIONAL { :alice " % " ?b }
                          VALUES ?a { :x \"lit\" } }")]
    (testing "joined with VALUES, the filter sees the VALUES var (RDF4J evaluates VALUES first)"
      (is (= 2 (count (parity! (q-values ":nick")))))
      ;; MemoryStore returns [] here: its statistics put the empty OPTIONAL
      ;; pattern before the VALUES table. RDF4J over RamaSail (the fallback
      ;; path) evaluates VALUES first, and the Rama path agrees with it.
      (is (= [{"a" "http://ex/x"}]
             (rows *rama* (q-values ":nope"))
             (fallback-rows *rama* (q-values ":nope")))))
    (testing "the Rama path and the fallback path agree"
      (doseq [q [(q-values ":nick")
                 (str P "SELECT * { FILTER(BOUND(?c)) OPTIONAL { :alice :nick ?n } ?d :city ?c }")]]
        (is (= (frequencies (rows *rama* q)) (frequencies (fallback-rows *rama* q))) q))))
  (testing "joined with a pattern, the filter keeps RDF4J's scope (no rows)"
    (is (empty? (parity! (str P "SELECT * { FILTER(BOUND(?c)) OPTIONAL { :alice :nick ?n } ?d :city ?c }"))))
    (is (empty? (parity! (str P "SELECT * { FILTER(BOUND(?c)) OPTIONAL { :alice :nope ?n } ?d :city ?c }")))))
  (testing "a FILTER after the OPTIONALs applies to the whole group"
    (is (= 1 (count (parity! (str P "SELECT * { OPTIONAL { :alice :nick ?b } FILTER(isIRI(?a) && ?b != \"Al\")
                                               VALUES ?a { :x \"lit\" } }")))))
    (is (= 2 (count (parity! (str P "SELECT * { OPTIONAL { :alice :nick ?b } OPTIONAL { :alice :city ?c }
                                               FILTER(isIRI(?a)) VALUES ?a { :x \"lit\" } }"))))))
  (testing "a subgroup FILTER does not see the VALUES of the outer group"
    (is (empty? (parity! (str P "SELECT * { { OPTIONAL { :alice :nick ?b } FILTER(isIRI(?a)) }
                                           VALUES ?a { :x \"lit\" } }"))))))

(deftest test-self-join-ordering-parity
  ;; Subjects of :w7c are {_:b1 _:b2 :i1 :i2}.
  (testing "!= : full parity (plain term inequality, blank nodes included)"
    (is (= 12 (count (parity! (str P "SELECT ?a ?b { ?a :w7c ?o . ?b :w7c ?o FILTER(?a != ?b) }"))))))
  ;; Ordering (< <= > >=) between subjects — IRIs and blank nodes — is a type
  ;; error in strict SPARQL, in RDF4J and (since Nov 4, 2026) in Rama: no rows.
  (doseq [op ["<" "<=" ">" ">="]]
    (testing op
      (is (empty? (parity! (str P "SELECT ?a ?b { ?a :w7c ?o . ?b :w7c ?o FILTER(?a " op " ?b) }"))))))
  (testing "STR(?a) < STR(?b): the strict-SPARQL ordering of IRI subjects (BSBM QJ4)"
    (doseq [op ["<" "<=" ">" ">=" "!="]]
      (parity! (str P "SELECT ?a ?b { ?a :city ?o . ?b :city ?o FILTER(STR(?a) " op " STR(?b)) }"))))
  (testing "plain self-join keeps ?a = ?b rows (W1)"
    (is (= 5 (count (parity! (str P "SELECT ?a ?b { ?a :city ?o . ?b :city ?o }"))))))
  (testing "self-join on unique objects (W1)"
    (is (= 3 (count (parity! (str P "SELECT ?a ?b { ?a :age ?x . ?b :age ?x }")))))))

(deftest test-w2-w3-parity
  (testing "DISTINCT + ORDER BY + LIMIT keeps the top-k in order (W2)"
    (parity! (str P "SELECT DISTINCT ?c { ?s :city ?c } ORDER BY DESC(?c) LIMIT 1") true)
    (parity! (str P "SELECT DISTINCT ?s ?age { ?s :age ?age } ORDER BY ?age LIMIT 2") true))
  (testing "GRAPH ?g ranges over named graphs only (W3)"
    (is (= 5 (count (parity! (str P "SELECT ?g ?s { GRAPH ?g { ?s ?p ?o } }")))))
    (parity! (str P "SELECT ?g ?s { GRAPH ?g { ?s ?p ?o } } LIMIT 5"))))

(deftest test-zero-length-path-in-filtered-graph
  ;; W3C pp35. A path inside GRAPH falls back to RDF4J's evaluation. Without
  ;; RDF4J's optimizer the filter is not folded into a constant graph, ?g stays
  ;; unbound inside the path, and RDF4J's ZeroLengthPathIteration (it dedupes
  ;; nodes across graphs) lost :a :p1* :a in ng1 (b, b instead of a, b, b).
  (is (= (frequencies [{"s" "http://ex/a" "t" "http://ex/a"}
                       {"s" "http://ex/a" "t" "http://ex/b"}
                       {"s" "http://ex/b" "t" "http://ex/b"}])
         (frequencies (parity! (str P "SELECT ?s ?t { GRAPH ?g { ?s :p1* ?t } FILTER(?g = :ng1) }"))))))

(deftest test-expression-parity
  ;; W4-W6: the shared term comparator (expr/terms-equal, compare-terms,
  ;; order-key) end to end — ORDER BY and MIN/MAX run in the module.
  (testing "ORDER BY strings / IRIs / dates by value (W5)"
    (parity! (str P "SELECT ?l { ?s :label ?l } ORDER BY ?l") true)
    (parity! (str P "SELECT ?l { ?s :label ?l } ORDER BY DESC(?l)") true)
    (parity! (str P "SELECT ?s { ?s :label ?l } ORDER BY ?s") true)
    (parity! (str P "SELECT ?s ?w { ?s :when ?w } ORDER BY ?w") true))
  (testing "MIN / MAX by value (W5)"
    (is (= [{"m" "\"New\""}] (parity! (str P "SELECT (MIN(?l) AS ?m) { ?s :label ?l FILTER(!isLiteral(?l) || LANG(?l) = \"\") }"))))
    (parity! (str P "SELECT (MAX(?l) AS ?m) (MIN(?s) AS ?n) { ?s :label ?l }"))
    (parity! (str P "SELECT (MIN(?w) AS ?m) (MAX(?w) AS ?n) { ?s :when ?w }")))
  (testing "REGEX on unescaped values (W4)"
    (is (= 2 (count (parity! (str P "SELECT ?s { ?s :label ?l FILTER(REGEX(?l, \"\\\\d\")) }"))))
        "x9 and line1\\nline2")
    (is (= 1 (count (parity! (str P "SELECT ?s { ?s :label ?l FILTER(REGEX(?l, \"\\\"\")) }")))))
    (is (= 1 (count (parity! (str P "SELECT ?s { ?s :label ?l FILTER(REGEX(?l, \"1.l\", \"s\")) }")))))
    (parity! (str P "SELECT ?s { ?s :label ?l FILTER(REGEX(?l, \"^caf\")) }")))
  (testing "boolean results vs boolean literals (W6)"
    (parity! (str P "SELECT ?s { ?s :name ?n OPTIONAL { ?s :age ?a } FILTER(BOUND(?a) = false) }"))
    (parity! (str P "SELECT ?s { ?s :name ?n OPTIONAL { ?s :age ?a } FILTER(BOUND(?a) IN (true)) }"))
    (parity! (str P "SELECT ?s ?b { ?s :name ?n OPTIONAL { ?s :age ?a } BIND(BOUND(?a) AS ?b) } ORDER BY ?b ?s") true))
  (testing "literals of different datatypes are unequal (= / !=)"
    (parity! (str P "SELECT ?s { ?s :age ?a FILTER(?a != \"x\"@en) }"))
    (parity! (str P "SELECT ?s { ?s :label ?l FILTER(?l != \"caf\u00e9\"@fr) }"))))

(deftest test-aggregate-and-comparison-semantics-parity
  ;; SPARQL 1.2 / XPath semantics where RDF4J follows the spec (Nov 17, 2026).
  ;; Not here: EBV of an invalid number and NaN = NaN, where RDF4J does not (expr-test).
  (testing "SUM / AVG / COUNT over no values: 0, 0, 0"
    (is (= [{"s" "\"0\"^^<http://www.w3.org/2001/XMLSchema#integer>"
             "a" "\"0\"^^<http://www.w3.org/2001/XMLSchema#integer>"
             "c" "\"0\"^^<http://www.w3.org/2001/XMLSchema#integer>"}]
           (parity! (str P "SELECT (SUM(?x) AS ?s) (AVG(?x) AS ?a) (COUNT(?x) AS ?c) { ?q :nothing ?x }")))))
  (testing "SUM / AVG of doubles stay xsd:double"
    (is (= [{"s" "\"4.0\"^^<http://www.w3.org/2001/XMLSchema#double>"
             "a" "\"2.0\"^^<http://www.w3.org/2001/XMLSchema#double>"}]
           (parity! (str P "SELECT (SUM(?x) AS ?s) (AVG(?x) AS ?a) { ?q :dbl ?x }")))))
  (testing "a non-numeric value makes SUM / AVG an error: one row, no bindings"
    (is (= [{}] (parity! (str P "SELECT (SUM(?x) AS ?s) (AVG(?x) AS ?a) { ?q :mixv ?x }")))))
  (testing "-0.0 = 0.0 = 0"
    (is (= 6 (count (parity! (str P "SELECT ?a ?b { ?a :zero ?x . ?b :zero ?y FILTER(?x = ?y && ?a != ?b) }")))))
    (parity! (str P "SELECT ?a { ?a :zero ?x FILTER(?x = 0) }")))
  (testing "REGEX flags: q literal, unknown flag an error, i over Unicode"
    (is (= 1 (count (parity! (str P "SELECT ?s { ?s :txt ?t FILTER(REGEX(?t, \".\", \"q\")) }")))))
    (is (empty? (parity! (str P "SELECT ?s { ?s :txt ?t FILTER(REGEX(?t, \"a\", \"z\")) }"))))
    (is (= 1 (count (parity! (str P "SELECT ?s { ?s :txt ?t FILTER(REGEX(?t, \"\u00e9cole\", \"i\")) }")))))))

(deftest test-property-lookup-rewrites-parity
  (testing "OPTIONAL lookups: missing and multi-valued properties"
    (parity! (str P "SELECT * { ?s :name ?n OPTIONAL { ?s :nick ?k } }"))
    (parity! (str P "SELECT * { ?s :name ?n OPTIONAL { ?s :nick ?k } OPTIONAL { ?s :age ?a } }"))
    (parity! (str P "SELECT ?s ?k { ?s :name ?n OPTIONAL { ?s :nick ?k } } ORDER BY ?k ?s") true))
  (testing "OPTIONALs sharing a variable do not commute"
    (parity! (str P "SELECT * { ?s :name ?n OPTIONAL { ?s :city ?x } OPTIONAL { ?s :age ?x } }"))
    (parity! (str P "SELECT * { ?s :name ?n OPTIONAL { ?s :age ?x } OPTIONAL { ?s :city ?x } }")))
  (testing "the optional variable is only possibly bound afterwards"
    (parity! (str P "SELECT ?s { ?s :name ?n OPTIONAL { ?s :nick ?k } FILTER(!BOUND(?k)) }"))
    (parity! (str P "SELECT * { ?s :name ?n OPTIONAL { ?s :nick ?k } ?s :city ?c }"))
    (parity! (str P "SELECT * { ?s :name ?n OPTIONAL { ?s :nick ?k } ?t :nick ?k }")))
  (testing "OPTIONAL with a filter stays conditional"
    (parity! (str P "SELECT * { ?s :name ?n OPTIONAL { ?s :age ?a FILTER(?a > 20) } }")))
  (testing "OPTIONAL over a possibly-unbound subject"
    (parity! (str P "SELECT * { { ?s :name ?n } UNION { ?t :city ?c } OPTIONAL { ?s :nick ?k } }")))
  (testing "property lookup on either side of an inner join"
    (parity! (str P "SELECT * { ?s :w7p <http://ex/v> . ?s :name ?n }"))
    (parity! (str P "SELECT * { ?s :name ?n . ?s :city \"NYC\" . ?s :nick ?k }"))))

(deftest test-limit-with-many-unmatched-rows
  (let [q (fn [tail] (str P "SELECT ?s { ?s :lp ?a . ?s :lq ?b } " tail))
        both? #(re-find #"http://ex/both/" (get % "s"))]
    (testing "without LIMIT the join has exactly the overlapping rows"
      (is (= 3 (count (parity! (q ""))))))
    (doseq [[tail expected] [["LIMIT 2" 2] ["LIMIT 3" 3] ["LIMIT 5" 3] ["OFFSET 1 LIMIT 5" 2] ["OFFSET 2 LIMIT 1" 1]]]
      (testing tail
        (let [r (rows *rama* (q tail))]
          (is (= expected (count r)))
          (is (= (count r) (count (rows *mem* (q tail)))))
          (is (every? both? r)))))
    (testing "OPTIONAL keeps unmatched rows, so LIMIT is met by the first attempt"
      (is (= 5 (count (rows *rama* (str P "SELECT ?s { ?s :lp ?a OPTIONAL { ?s :lq ?b } } LIMIT 5"))))))))

(defn- with-statements
  "Add `stmts` ([s p o g?], local names under http://ex/ or full IRIs, g nil for the default
   graph; o a string literal when it starts with \") to BOTH stores, run f,
   then remove them again, so the shared dataset stays unchanged."
  [stmts f]
  (let [vf (SimpleValueFactory/getInstance)
        iri #(.createIRI vf (if (.contains ^String % "://") % (str "http://ex/" %)))
        value #(if (= \" (first %)) (.createLiteral vf ^String (subs % 1)) (iri %))
        apply! (fn [repo add?]
                 (with-open [c (.getConnection ^SailRepository repo)]
                   (.begin c)
                   (doseq [[s p o g] stmts]
                     (let [ctx (into-array Resource (if g [(iri g)] []))]
                       (if add?
                         (.add c ^Resource (iri s) ^org.eclipse.rdf4j.model.IRI (iri p)
                               ^org.eclipse.rdf4j.model.Value (value o) ^"[Lorg.eclipse.rdf4j.model.Resource;" ctx)
                         (.remove c ^Resource (iri s) ^org.eclipse.rdf4j.model.IRI (iri p)
                                  ^org.eclipse.rdf4j.model.Value (value o) ^"[Lorg.eclipse.rdf4j.model.Resource;" ctx))))
                   (.commit c)))]
    (apply! *mem* true) (apply! *rama* true) (wait-mb! *ipc*)
    (try (f)
         (finally (apply! *mem* false) (apply! *rama* false) (wait-mb! *ipc*)))))

(def ^:private RDF-TYPE "http://www.w3.org/1999/02/22-rdf-syntax-ns#type")

(def ^:private multi-graph-statements
  "Triples stored in several graphs (nil = the default graph). Outside GRAPH a
   pattern matches every graph, and RDF4J returns one row per stored copy."
  (let [t #(vector %1 RDF-TYPE %2 %3)]
    [["d1" "dp" "d2" nil] ["d1" "dp" "d2" "dg1"] ["d1" "dp" "d2" "dg2"]
     ["d2" "dp" "d3" "dg1"] ["d2" "dp" "d3" "dg2"]
     ["d3" "dp" "d1" nil]
     ["d1" "dr" "\"x" nil] ["d1" "dr" "\"x" "dg1"]
     ["d2" "dr" "\"y" "dg2"]
     ["d2" "dq" "d4" nil]
     (t "d1" "DupType" nil) (t "d1" "DupType" "dg1") (t "d2" "DupType" "dg2")]))

(deftest test-triple-in-several-graphs-parity
  ;; A triple stored in N graphs matches a default-graph pattern N times, as in
  ;; RDF4J (SPARQL itself defines the default graph as a set: README, "RDF4J SAIL
  ;; Compliance"). Each case targets one Rama operator.
  (with-statements
    multi-graph-statements
    (fn []
      (let [Q #(str P "PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> " %)]
        (testing "single pattern (find-bgp), with and without constants"
          (is (= 3 (count (parity! (Q "SELECT ?o { :d1 :dp ?o }")))))
          (is (= 6 (count (parity! (Q "SELECT ?s ?o { ?s :dp ?o }")))))
          (parity! (Q "SELECT ?s { ?s :dp :d2 }"))
          (parity! (Q "SELECT ?s ?p { ?s ?p :d2 }"))
          (is (= [{"n" "\"6\"^^<http://www.w3.org/2001/XMLSchema#integer>"}]
                 (parity! (Q "SELECT (COUNT(*) AS ?n) { ?s :dp ?o }"))))
          (parity! (Q "SELECT ?s ?o { ?s :dp ?o } ORDER BY ?s ?o") true))
        (testing "DISTINCT and GRAPH are unaffected"
          (is (= 3 (count (parity! (Q "SELECT DISTINCT ?s ?o { ?s :dp ?o }")))))
          (is (= 4 (count (parity! (Q "SELECT ?g ?s ?o { GRAPH ?g { ?s :dp ?o } }")))))
          (is (= 1 (count (parity! (Q "SELECT ?o { GRAPH :dg1 { :d1 :dp ?o } }"))))))
        (testing "joins"
          (parity! (Q "SELECT * { ?s :dp ?o . ?o :dp ?x }"))
          (parity! (Q "SELECT * { ?s :dp ?o . ?o :dq ?x }"))
          (parity! (Q "SELECT * { ?s :dp ?o . ?s :dr ?x }"))
          (parity! (Q "SELECT * { ?a :dp ?o . ?b :dp ?o }"))
          (parity! (Q "SELECT * { ?a :dp ?o . ?b :dp ?o FILTER(?a != ?b) }"))
          (parity! (Q "SELECT * { ?s :dp ?o OPTIONAL { ?s :dr ?x } }"))
          (parity! (Q "SELECT * { ?s :dp ?o OPTIONAL { ?o :dr ?x } }"))
          (parity! (Q "SELECT * { { ?s :dp ?o } UNION { ?s :dr ?o } }")))
        (testing "rdf:type lookups"
          (is (= 3 (count (parity! (Q "SELECT ?s { ?s rdf:type :DupType }")))))
          (parity! (Q "SELECT ?s ?t { ?s a ?t . ?s :dp :d2 }"))
          (parity! (Q "SELECT ?s ?o { ?s a :DupType . ?s :dp ?o }"))
          (parity! (Q "SELECT ?t { :d1 a ?t }")))
        (testing "aggregates and LIMIT"
          (parity! (Q "SELECT ?s (COUNT(?o) AS ?n) { ?s :dp ?o } GROUP BY ?s"))
          (is (= 4 (count (rows *rama* (Q "SELECT ?s ?o { ?s :dp ?o } LIMIT 4")))))
          (is (= [{}] (rows *rama* (Q "SELECT * { :d1 :dp :d2 } LIMIT 1")))))
        (testing "property paths"
          (parity! (Q "SELECT ?s ?o { ?s :dp+ ?o }"))
          (parity! (Q "SELECT ?s ?o { ?s :dp* ?o }"))
          (parity! (Q "SELECT ?o { :d1 :dp/:dp ?o }")))))))

;;; ---------------------------------------------------------------------------
;;; EXISTS, NOT EXISTS, MINUS
;;; ---------------------------------------------------------------------------

(def ^:private exists-statements
  "x1..x4 have :ev values, some closed, linked or in several graphs."
  [["x1" "ev" "y1" nil] ["x1" "ev" "y1" "eg1"] ["x2" "ev" "y2" nil] ["x3" "ev" "y3" nil] ["x4" "ev" "y4" "eg1"]
   ["x1" "closed" "yes" nil] ["x3" "closed" "no" nil] ["x3" "closed" "yes" "eg1"]
   ["x2" "alt" "y2" nil] ["x3" "alt" "y1" nil] ["x3" "alt" "y3" nil] ["x4" "alt" "y2" "eg1"]
   ["x2" "nxt" "x1" nil] ["x3" "nxt" "x2" nil] ["x1" "nxt" "x3" "eg1"]
   ["x1" RDF-TYPE "ET" nil] ["x3" RDF-TYPE "ET" "eg1"] ["blocker" "blocks" "x2" nil]])

(def ^:private compiled-exists-queries
  ["?s :ev ?v FILTER NOT EXISTS { ?s :closed ?c }"
   "?s :ev ?v FILTER EXISTS { ?s :closed ?c }"
   "?s :ev ?v MINUS { ?s :closed ?c }"
   "?s :ev ?v MINUS { ?x :closed ?c }"
   "?s :ev ?v MINUS { ?s :closed ?c } ?s :nxt ?n"
   "{ ?s :ev ?v FILTER NOT EXISTS { ?s :closed ?c } } ?s :nxt ?n"
   "?s :ev ?v FILTER NOT EXISTS { ?x :closed ?c }"
   "?s :ev ?v FILTER NOT EXISTS { ?x :unused ?c }"
   "?s :ev ?v FILTER NOT EXISTS { ?s :alt ?w FILTER(?w != ?v) }"
   "?s :ev ?v MINUS { ?s :alt ?w FILTER(?w != ?v) }"
   "?s :ev ?v FILTER NOT EXISTS { ?s :alt ?v }"
   "?s :ev ?v FILTER NOT EXISTS { ?s :closed :yes }"
   "?s :ev ?v FILTER NOT EXISTS { ?s a :ET }"
   "?s :ev ?v FILTER NOT EXISTS { :blocker :blocks ?s }"
   "?s :ev ?v FILTER NOT EXISTS { ?p :nxt ?s }"
   "?s :ev ?v FILTER NOT EXISTS { ?s :nxt ?n . ?n :closed :yes }"
   "?s :ev ?v FILTER NOT EXISTS { ?p :nxt ?s FILTER NOT EXISTS { ?p :closed ?z } }"
   "?s :ev ?v FILTER(?s != :x2 && EXISTS { { ?s :closed ?c } UNION { ?s :alt ?c } })"
   "?s :ev ?v FILTER NOT EXISTS { ?s :closed ?c } FILTER NOT EXISTS { ?s :alt ?w } FILTER(isIRI(?v))"
   "?s :ev ?v OPTIONAL { ?s :alt ?w } FILTER NOT EXISTS { ?x :alt ?w FILTER(?x != ?s) }"
   "?s :ev ?v OPTIONAL { ?s :alt ?w } MINUS { ?s :alt ?w }"
   "?s :ev ?v FILTER NOT EXISTS { VALUES (?s ?v) { (:x1 UNDEF) (UNDEF :y3) } }"
   "GRAPH ?g { ?s :ev ?v FILTER NOT EXISTS { ?s :alt ?w } }"
   "GRAPH ?g { ?s :ev ?v } MINUS { GRAPH ?g { ?s :closed ?c } }"
   "?s :ev ?v FILTER NOT EXISTS { GRAPH :eg1 { ?s :closed ?c } }"
   "{ ?s :ev ?v MINUS { ?s :closed ?c } } UNION { ?s :alt ?v FILTER EXISTS { ?s :nxt ?n } }"
   "FILTER NOT EXISTS { ?s :unused ?o }"
   "?s :ev ?v FILTER NOT EXISTS {}"
   ;; no chain of lookups on the right
   "?s :ev ?v FILTER NOT EXISTS { ?x ?p ?s }"
   "?s :ev ?v FILTER NOT EXISTS { ?s ?p ?x FILTER(?x != ?v) }"
   "?s :ev ?v FILTER NOT EXISTS { { ?s :closed ?c } UNION { ?x :blocks ?s } }"
   "?s :ev ?v FILTER NOT EXISTS { GRAPH ?g { ?s :closed ?c } }"
   "?s :ev ?v FILTER EXISTS { { ?s :alt ?v } UNION { ?v :nxt ?s } }"
   "?s :ev ?v FILTER NOT EXISTS { VALUES ?s { :x1 :x2 } { ?s :alt ?x } UNION { ?s :closed ?x } }"
   ;; ?s = <iri> on the left is a point lookup
   "?s :ev ?v FILTER(?s = :x1) FILTER NOT EXISTS { ?s :closed ?c }"
   "?s :ev ?v . ?s :alt ?w FILTER(sameTerm(:x3, ?s) && ?w != ?v) FILTER EXISTS { ?s ?p ?w }"
   "?s :ev ?v FILTER(?v = :y1) FILTER(?s = :x2) MINUS { ?s :alt ?v }"])

(def ^:private fallback-exists-queries
  ["?s :ev ?v FILTER(?s = :x2 || EXISTS { ?s :closed ?c })"
   "?s :ev ?v BIND(EXISTS { ?s :closed ?c } AS ?e)"
   "?s :ev ?v OPTIONAL { ?s :alt ?w FILTER NOT EXISTS { ?s :closed ?c } }"
   "?s :ev ?v FILTER NOT EXISTS { ?p :nxt ?s FILTER NOT EXISTS { ?p :alt ?v } }"
   "?s :ev ?v FILTER NOT EXISTS { ?s :nxt+ :x1 }"
   ;; the filter is parsed below the pattern that binds ?n
   "?s :ev ?v FILTER NOT EXISTS { ?x :blocks ?n } OPTIONAL { ?s :closed ?c } ?s :nxt ?n"
   "FILTER NOT EXISTS { ?x :blocks ?n } OPTIONAL { ?x1 :unused ?c } ?s :nxt ?n"
   "?s :ev ?v FILTER(?n != :x1) MINUS { ?s a :ET } ?s :nxt ?n"
   "?s :ev ?v OPTIONAL { ?s :alt ?w } MINUS { ?x :alt ?w }"
   ;; RDF4J departs from the SPARQL spec on these; we keep its answers
   "?s :ev ?v MINUS { ?s :alt ?w } ?s2 :alt ?w"
   "?s :nxt ?n OPTIONAL { ?x :ev ?v MINUS { ?y :closed ?c } }"
   "?s :ev ?v FILTER NOT EXISTS { ?x :closed :yes FILTER(?s = :x1) }"
   "?s :ev ?v FILTER NOT EXISTS { ?x :closed :yes FILTER(sameTerm(?s, :x1)) }"
   "?s :ev ?v FILTER NOT EXISTS { VALUES ?s { :x1 } }"
   "VALUES ?s { :x1 UNDEF } ?s :ev ?v FILTER NOT EXISTS { ?s :closed ?c }"
   "{ ?s :ev ?v FILTER NOT EXISTS { ?s :nxt ?n } } ?x :nxt ?n"
   ;; an UNDEF row shares no variable with the left, so it removes nothing
   "?s :ev ?v MINUS { VALUES (?s ?k) { (:x1 1) (UNDEF 2) } }"])

(defn- fallbacks []
  (.get ^Counter$Child (.labels metrics/query-total (into-array String ["fallback"]))))

(deftest test-exists-and-minus-parity
  (with-statements
    exists-statements
    (fn []
      (doseq [[queries fallback?] [[compiled-exists-queries false] [fallback-exists-queries true]]
              q queries
              :let [q (str P "SELECT * { " q " }")
                    before (fallbacks)
                    expected (frequencies (parity! q))]]
        (is (= fallback? (< before (fallbacks))) (str (if fallback? "evaluated by RDF4J: " "runs as a Rama plan: ") q))
        (is (= expected (frequencies (fallback-rows *rama* q))) (str "RDF4J over RamaSail agrees: " q))
        ;; this store is so small that its plans would never read one key at a time
        (with-redefs [opt/scanned-rows-per-key 1/1000
                      opt/keyed-lookup (constantly nil)]
          (is (= expected (frequencies (rows *rama* q))) (str "one key at a time: " q)))))))

(deftest test-leading-minus-is-left-to-rdf4j
  ;; RDF4J's answer depends on its join order, so MemoryStore's may differ
  (with-statements
    exists-statements
    (fn []
      (let [q (str P "SELECT * { MINUS { ?s :closed ?c } ?s :ev ?v }")
            before (fallbacks)]
        (is (= (frequencies (fallback-rows *rama* q)) (frequencies (rows *rama* q))))
        (is (< before (fallbacks)))))))

(deftest test-initial-bindings-parity
  ;; The Rama path substitutes a pre-bound variable into the patterns; the rows
  ;; must still hold it.
  (with-statements
    exists-statements
    (fn []
      (let [bound-rows (fn [repo q]
                         (with-open [c (.getConnection repo)]
                           (let [tq (.prepareTupleQuery c (str P q))]
                             (.setBinding tq "s" (.createIRI (SimpleValueFactory/getInstance) "http://ex/x3"))
                             (with-open [it (.evaluate tq)]
                               (frequencies (map (fn [bs] (into {} (for [b bs] [(.getName b) (str (.getValue b))])))
                                                 (iterator-seq it)))))))]
        (doseq [q ["SELECT * { ?s :ev ?v }"
                   "SELECT ?v { ?s :ev ?v }"
                   "SELECT ?s (COUNT(?v) AS ?n) { ?s :ev ?v } GROUP BY ?s"
                   "SELECT DISTINCT ?s { ?s :alt ?v } ORDER BY ?s"
                   "SELECT * { ?s :ev ?v } LIMIT 1"
                   ;; expressions and VALUES see the bound value too
                   "SELECT ?v ?b ?t { ?s :ev ?v BIND(BOUND(?s) AS ?b) BIND(STR(?s) AS ?t) }"
                   "SELECT ?v { ?s :ev ?v FILTER(BOUND(?s)) }"
                   "SELECT (COUNT(?s) AS ?n) (MIN(STR(?s)) AS ?m) { ?s :ev ?v }"
                   "SELECT ?x { ?x :ev ?v } ORDER BY (?x = ?s) ?x LIMIT 2"
                   "SELECT * { VALUES ?s { :x1 :x3 } ?s :ev ?v }"
                   "SELECT * { VALUES (?s ?k) { (:x1 1) (UNDEF 2) (:x3 3) } ?s :ev ?v }"
                   "SELECT ?s ?v { ?x :ev ?v }"
                   "SELECT * { VALUES (?s ?k) { (:x1 1) (UNDEF 2) } }"
                   "SELECT * { ?x :ev ?v OPTIONAL { ?s :alt ?v } }"
                   "SELECT * { ?s :ev ?v FILTER NOT EXISTS { ?s :closed :maybe } }"
                   "SELECT * { ?s :ev ?v FILTER NOT EXISTS { ?s :closed :yes } }"
                   "SELECT * { ?s :ev ?v FILTER EXISTS { ?s :alt ?w FILTER(?w != ?v) } }"
                   "SELECT * { ?s :ev ?v MINUS { ?s :closed ?c } }"
                   "SELECT * { ?s :ev ?v MINUS { ?x :closed ?c } }"
                   ;; an aggregate over a MINUS that leaves no rows
                   "SELECT (COUNT(?s) AS ?n) { ?s :ev ?v MINUS { ?s :closed ?c } }"
                   "SELECT * { ?s :ev ?v FILTER NOT EXISTS { VALUES ?s { :x1 :x2 } } }"
                   "SELECT * { ?s :ev ?v FILTER EXISTS { VALUES ?s { :x1 :x3 } } }"
                   "SELECT * { ?s :ev ?v MINUS { VALUES ?s { :x1 } } }"
                   "SELECT * { ?s :ev ?v MINUS { VALUES (?s ?v) { (UNDEF :y1) (:x1 :y3) } } }"
                   "SELECT ?b { ?s :ev ?v BIND(STR(?s) AS ?b) FILTER NOT EXISTS { ?s :nope ?c } } ORDER BY (?v = ?s)"]]
          (is (= (bound-rows *mem* q) (bound-rows *rama* q)) q))))))

(deftest test-module-without-semi-joins
  ;; a module deployed before EXISTS and MINUS plans: no such query topology
  (let [foreign-query rama/foreign-query
        sail (with-redefs [rama/foreign-query (fn [cluster module topology]
                                                (when (= "semi-join" topology)
                                                  (throw (ex-info "Topology does not exist" {})))
                                                (foreign-query cluster module topology))]
               (rsail/create-rama-sail *ipc* module-name))
        repo (doto (SailRepository. sail) (.init))]
    (try
      (doseq [q ["?s :name ?n FILTER NOT EXISTS { ?s :city ?c }"
                 "{ ?s :name ?n MINUS { ?s :city ?c } } UNION { ?s :city ?n }"]
              :let [q (str P "SELECT * { " q " }")
                    before (fallbacks)]]
        (is (= (frequencies (rows *mem* q)) (frequencies (rows repo q))) q)
        (is (= 1.0 (- (fallbacks) before)) "evaluated by RDF4J"))
      (let [before (fallbacks)]
        (rows repo (str P "SELECT * { ?s :name ?n }"))
        (is (= before (fallbacks)) "other queries run as Rama plans"))
      (finally (.shutDown repo)))))

(deftest test-fallback-error-option
  (let [strict (doto (SailRepository. (rsail/create-rama-sail *ipc* module-name {:fallback :error})) (.init))
        from-graph (str P "SELECT * FROM :g { ?s :inGraph ?o }")]
    (try
      (is (= 4 (count (rows strict (str P "SELECT * { ?s :name ?n }")))))
      (is (= 1 (count (rows strict (str P "SELECT * { ?s :name ?n FILTER NOT EXISTS { ?s :city ?c } }")))))
      (doseq [q [(str P "SELECT * { ?s :name ?n BIND(UCASE(?n) AS ?u) }") from-graph]]
        (is (seq (rows *rama* q)) "answered by RDF4J by default")
        (is (thrown-with-msg? QueryEvaluationException #":fallback :error" (rows strict q)) q))
      (is (= 2 (count (fallback-rows strict from-graph)))
          "a transaction with uncommitted changes still reads its own writes through RDF4J")
      (finally (.shutDown strict)))))

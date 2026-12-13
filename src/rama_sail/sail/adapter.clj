(ns rama-sail.sail.adapter
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [clojure.tools.logging :as log]
            [com.rpl.rama :as rama]
            [rama-sail.errors :as errors]
            [rama-sail.metrics :as metrics]
            [rama-sail.sail.compilation :refer [tuple-expr->plan apply-initial-bindings]]
            [rama-sail.sail.optimization :as opt :refer [*predicate-stats* *global-stats* optimize-plan]]
            [rama-sail.sail.serialization :as ser :refer [val->str str->val DEFAULT-CONTEXT-VAL VF]]
            [rama-sail.sail.triple-refs :as triple-refs])
  (:import (com.rpl.rama.test InProcessCluster)
           (java.util Iterator)
           (java.util.function Supplier)
           (org.eclipse.rdf4j.common.transaction IsolationLevels)
           (org.eclipse.rdf4j.query QueryInterruptedException)
           (org.eclipse.rdf4j.query.algebra.evaluation EvaluationStrategy TripleSource)
           (org.eclipse.rdf4j.query.algebra.evaluation.federation FederatedServiceResolver)
           (org.eclipse.rdf4j.query.algebra.evaluation.impl DefaultEvaluationStrategyFactory EvaluationStatistics)
           (org.eclipse.rdf4j.collection.factory.impl DefaultCollectionFactory)
           [org.eclipse.rdf4j.sail.helpers AbstractSail AbstractSailConnection]
           [org.eclipse.rdf4j.model Value Resource Statement IRI Namespace]
           [org.eclipse.rdf4j.model.impl SimpleNamespace]
           [org.eclipse.rdf4j.query.algebra TupleExpr]
           [org.eclipse.rdf4j.query BindingSet Dataset QueryEvaluationException]
           [org.eclipse.rdf4j.common.iteration CloseableIteration CloseableIteratorIteration]))

;; Default query timeout: 60 seconds
(def DEFAULT-QUERY-TIMEOUT-MS 60000)

(defn- estimate-query-complexity
  "Estimate query complexity by counting operators in the plan.
   Returns a map with :joins, :bgps, :optionals counts for complexity assessment."
  [plan]
  (let [ops (frequencies (keep #(when (map? %) (:op %)) (tree-seq coll? seq plan)))]
    {:joins (get ops :join 0) :bgps (get ops :bgp 0) :optionals (get ops :left-join 0)}))

(defn- warn-complex-query
  "Log warning for potentially slow queries based on complexity and timeout.
   Warns if multi-join query has insufficient timeout."
  [plan timeout-ms]
  (let [{:keys [joins bgps optionals]} (estimate-query-complexity plan)
        total-joins (+ joins optionals)]
    (when (and (> total-joins 3) (< timeout-ms 30000))
      (log/warn "Complex query with" total-joins "joins and" timeout-ms "ms timeout. "
                "Consider increasing timeout for multi-join queries."))
    (when (> total-joins 5)
      (log/debug "Query complexity:" joins "inner joins," optionals "left joins," bgps "BGPs"))))

(defn invoke-query-with-timeout
  "Invoke a Rama query with timeout. Throws QueryInterruptedException on timeout.

   IMPORTANT: Query cancellation is best-effort only. On timeout:
   - Client receives QueryInterruptedException immediately
   - Rama cluster query may continue to completion
   - Resources on cluster are NOT released until query finishes

   For long-running queries, consider:
   - Using smaller result limits (LIMIT clause)
   - Breaking into multiple smaller queries
   - Increasing the timeout (via :query-timeout-ms option)

   Args:
     query-qt   - The Rama query topology handle
     timeout-ms - Maximum time to wait in milliseconds
     args       - Arguments to pass to the query topology

   Returns:
     Query results if completed within timeout

   Throws:
     QueryInterruptedException if timeout is reached"
  [query-qt timeout-ms & args]
  (let [start-time (System/currentTimeMillis)
        result-future (future (apply rama/foreign-invoke-query query-qt args))
        result (try
                 (deref result-future timeout-ms ::timeout)
                 (catch java.util.concurrent.ExecutionException e
                   ;; deref wraps the query's own exception: rethrow that, so
                   ;; errors/wrap-rama-exception sees the Rama exception class
                   (throw (or (.getCause e) e))))]
    (if (= result ::timeout)
      (do
        ;; Attempt to cancel. Returns true if cancellation was requested successfully,
        ;; false if the task already completed or was already cancelled.
        (let [cancelled (future-cancel result-future)
              elapsed (- (System/currentTimeMillis) start-time)]
          (log/warn (str "Query timeout after " elapsed "ms (limit: " timeout-ms "ms). "
                         "Cancellation " (if cancelled "requested" "skipped (task already completed)") ". "
                         "Note: Rama cluster query may continue running. "
                         "Consider reducing result size or query complexity.")))
        (throw (QueryInterruptedException.
                (str "Query timeout after " timeout-ms "ms. "
                     "Consider reducing result size or increasing timeout."))))
      result)))

;;; -----------------------------------------------------------------------------
;;; 4. SAIL Connection Helpers
;;; -----------------------------------------------------------------------------

;; --- Error Handling ---

(defn- with-sail-error-handling
  "Execute a function with standardized SAIL error handling.
   On exception, logs a warning and returns default-val."
  [label default-val f]
  (try
    (f)
    (catch Exception e
      (log/warn label "failed:" (.getMessage e))
      default-val)))

(defn- array-empty?
  "Check if a Java array is nil or empty. Safe for use with contexts parameters."
  [^objects arr]
  (or (nil? arr) (zero? (alength arr))))

(defn- ->empty-iteration
  "Create an empty CloseableIteratorIteration."
  []
  (CloseableIteratorIteration. (java.util.Collections/emptyIterator)))

(defn- ->closeable-iteration
  "Create a CloseableIteratorIteration from a collection."
  [^java.util.Collection coll]
  (CloseableIteratorIteration. (.iterator coll)))

(defn- ->counted-closeable-iteration
  "Create CloseableIteration that counts results lazily during iteration.
   Avoids forcing full materialization of lazy sequences for logging purposes.
   The count is logged and exported to metrics when the iteration is closed."
  [coll]
  (let [^Iterator iter (.iterator ^java.util.Collection coll)
        result-count (atom 0)
        closed? (atom false)]
    (reify org.eclipse.rdf4j.common.iteration.CloseableIteration
      (hasNext [_] (.hasNext iter))
      (next [_]
        (swap! result-count inc)
        (.next iter))
      (remove [_] (.remove iter))
      (close [_]
        (when (compare-and-set! closed? false true)
          (metrics/record-result-size @result-count)
          (log/debug "Query returned" @result-count "results"))))))

;; --- Statement Pattern Matching ---

(defn- matches-removal-pattern?
  "Check if a pending add operation matches the removal pattern."
  [[op [qs qp qo qc]] s-str p-str o-str c-str]
  (and (= op :add)
       (or (nil? s-str) (= s-str qs))
       (or (nil? p-str) (= p-str qp))
       (or (nil? o-str) (= o-str qo))
       (or (nil? c-str) (= c-str qc))))

(defn- matches-query-pattern?
  "Check if a quad matches a query pattern (s/p/o/c, nils are wildcards)."
  [[qs qp qo qc] s-pat p-pat o-pat c-pat]
  (and (or (nil? s-pat) (= s-pat qs))
       (or (nil? p-pat) (= p-pat qp))
       (or (nil? o-pat) (= o-pat qo))
       (or (nil? c-pat) (= c-pat qc))))

;; --- Pending Operations Processing ---

(defn- compute-pending-net-state
  "Compute net effect of pending ops (order matters!).
   Returns {:adds #{quads} :dels #{quads} :cleared-contexts #{contexts}}

   Handles :clear-context by:
   1. Removing all pending adds for that context
   2. Adding context to cleared-contexts set (so committed statements can be filtered)"
  [pending-ops]
  (reduce (fn [state [op quad]]
            (case op
              :add (-> state
                       (update :adds conj quad)
                       (update :dels disj quad))
              :del (-> state
                       (update :adds disj quad)
                       (update :dels conj quad))
              :clear-context
              ;; quad is [nil nil nil ctx] - extract context
              (let [ctx (nth quad 3)]
                (-> state
                    ;; Remove all pending adds for this context
                    (update :adds (fn [adds]
                                    (into #{} (remove #(= (nth % 3) ctx) adds))))
                    ;; Track cleared context so we can filter committed statements
                    (update :cleared-contexts (fnil conj #{}) ctx)))
              state))
          {:adds #{} :dels #{} :cleared-contexts #{}}
          pending-ops))

(defn- compute-commit-ops
  "Compute net operations to send to depot at commit time.
   Cancels quads that are both added and deleted in the same transaction,
   since within a single Rama microbatch, add and del of the same quad
   cannot see each other's state changes (different DAG levels in <<cond).

   Uses last-write-wins: for each quad, the LAST operation in the pending-ops wins.
   Emits :clear-context ops in-place (not grouped at the end) so that tx-time
   assignment in commitInternal reflects the original transaction intent.
   Ops before a clear for the same context are discarded (subsumed by the clear).
   Only ops after a clear survive and follow it in the output."
  [pending-ops]
  (let [{:keys [pending output]}
        (reduce
         (fn [{:keys [pending output]} [op quad]]
           (case op
             :add {:pending (assoc pending quad :add)
                   :output output}
             :del {:pending (assoc pending quad :del)
                   :output output}
             :clear-context
             (let [ctx (nth quad 3)
                   ;; Discard all pending ops for this context (subsumed by clear)
                   remaining (into {} (remove (fn [[q _]] (= (nth q 3) ctx))) pending)]
               {:pending remaining
                :output (conj output [:clear-context [nil nil nil ctx]])})))
         {:pending {} :output []}
         pending-ops)]
    ;; Flush remaining pending ops (these are post-clear or uncleared ops)
    (into output (map (fn [[q op]] [op q])) pending)))

(defn- assign-commit-tx-times
  "Turn net commit ops into depot records `[op quad tx-time]`.

   The indexer's :clear-context deletes a quad iff `clear-tx >= creation-tx`, and
   a clear and an add of the same quad land on different partitions (context vs
   subject), so their relative order inside a microbatch is decided only by these
   stamps. Within one commit the only ordering that matters is clear-vs-quad-op:
   an op AFTER a clear must stamp strictly later; an op BEFORE a clear must not
   stamp later. So the stamp is `tx-time + epoch`, where the epoch advances only
   at a clear -> quad-op boundary. Consecutive clears share a stamp, and so do
   consecutive quad ops.

   With compute-commit-ops' output shape ([clears..., quad-ops...]) this yields at
   most two stamps, tx-time and tx-time+1, regardless of commit size. (Stamping
   `tx-time + op-index` future-dated an N-op commit by N ms, so a CLEAR/DROP
   issued shortly after a bulk load skipped most of its quads.)

   These stamps take effect only on a module without commit records, where each
   op is its own depot record. A module with commit records replaces them when
   it queues the commit (rama-sail.module.indexer/stamp-commit-ops: same epoch
   rule, from the commit log's own clock), so the order of two commits never
   depends on the committing clients' clocks."
  [ops tx-time]
  (first
   (reduce (fn [[records epoch prev-clear?] [op-type quad]]
             (let [clear? (= op-type :clear-context)
                   epoch (if (and prev-clear? (not clear?)) (inc epoch) epoch)]
               [(conj records [op-type quad (+ tx-time epoch)]) epoch clear?]))
           [[] 0 false]
           ops)))

(def ^:const DEFAULT-COMMIT-CHUNK-SIZE
  "Most ops per :commit depot record. A commit up to this size is one record,
   appended all-or-nothing; a larger one is split into several records, each
   atomic on its own. Must not exceed the indexer's max-commit-ops."
  5000)

(defn- commit-depot-records
  "Depot records for one commit's stamped ops (from assign-commit-tx-times).
   With commit records, chunks of up to `chunk-size` ops become
   `[:commit ops]` records, which the indexer queues and applies in append
   order; without (a module that predates them), each op is its own record."
  [stamped-ops commit-records? chunk-size]
  (if commit-records?
    (mapv (fn [chunk] [:commit (vec chunk)]) (partition-all chunk-size stamped-ops))
    stamped-ops))

(defn- record-op-count [record]
  (if (= :commit (first record)) (count (second record)) 1))

(defn- find-matching-pending-adds
  "Find pending add operations matching a removal pattern."
  [pending-ops s-str p-str o-str c-str]
  (filter #(matches-removal-pattern? % s-str p-str o-str c-str) pending-ops))

;; --- Statement Conversion ---

(defn- quad->statement
  "Convert a quad tuple to an RDF4J Statement."
  [[qs qp qo qc]]
  (.createStatement VF
                    (ser/str->resource qs)
                    ^IRI (str->val qp)
                    (str->val qo)
                    (when (and qc (not= qc DEFAULT-CONTEXT-VAL))
                      (ser/str->resource qc))))

(defn- statement->quad
  "Convert an RDF4J Statement to a quad tuple."
  [^Statement st]
  [(val->str (.getSubject st))
   (val->str (.getPredicate st))
   (val->str (.getObject st))
   (if-let [ctx (.getContext st)]
     (val->str ctx)
     DEFAULT-CONTEXT-VAL)])

;; --- Query Execution ---

(defn- execute-bgp-query
  "Execute a BGP query against Rama and return statements."
  [query-qt timeout-ms s p o c-val s-val p-val o-val]
  (let [plan-c (if (nil? c-val) "?c" c-val)
        plan {:op :bgp
              :pattern {:s s-val :p p-val :o o-val :c plan-c}}
        rama-results (invoke-query-with-timeout query-qt timeout-ms plan)]
    (map (fn [binding]
           (let [rs (if s s (ser/str->resource (get binding "?s")))
                 rp (if p p (str->val (get binding "?p")))
                 ro (if o o (str->val (get binding "?o")))
                 rc (if (some? c-val)
                      (if (= c-val DEFAULT-CONTEXT-VAL) nil (str->val c-val))
                      (let [res-c (get binding "?c")]
                        (if (and res-c (not= res-c DEFAULT-CONTEXT-VAL))
                          (str->val res-c)
                          nil)))]
             (.createStatement VF rs rp ro rc)))
         rama-results)))

;; --- Result Merging ---

(defn- merge-pending-with-committed
  "Merge pending operations with committed statements, returning final statement list."
  [committed-statements pending-del-set pending-add-stmts]
  (let [;; Filter out deleted statements
        filtered-committed (remove #(pending-del-set (statement->quad %)) committed-statements)
        ;; Get committed quads to avoid duplicates
        committed-quad-set (set (map statement->quad filtered-committed))
        ;; Only add new pending statements
        new-pending-adds (remove #(committed-quad-set (statement->quad %)) pending-add-stmts)]
    (vec (concat filtered-committed new-pending-adds))))

;;; -----------------------------------------------------------------------------
;;; 5. SAIL Connection & Factory
;;; -----------------------------------------------------------------------------

(defn- depot-end-offsets
  "partition -> end offset, for every partition of `depot`."
  [depot]
  (into {} (for [part (range (:num-partitions (rama/foreign-object-info depot)))]
             [part (:end-offset (rama/foreign-depot-partition-info depot part))])))

(defn- processed-past?
  "True when microbatch topology `topology` has committed every record of
   `depot-name` below `targets` (partition -> offset). Reads
   rama/microbatch-depot-info, which reports per partition the offset range of
   the topology's latest microbatch: records below its start offset belong to
   earlier, committed microbatches whether the latest one is still running or
   not (at most one extra microbatch of waiting)."
  [cluster module-name topology depot-name targets]
  (let [parts (get-in (rama/microbatch-depot-info cluster module-name topology)
                      [module-name depot-name])]
    (every? (fn [[part target]]
              (let [etls (vals (get parts part))]
                (and (seq etls)
                     (every? #(>= (long (:start-offset %)) (long target)) etls))))
            targets)))

(defn- await-processed!
  "Waits until `topology` has committed every record appended to `depot` so
   far (by any client). Returns false at `deadline`."
  [cluster module-name topology depot depot-name deadline]
  (let [targets (depot-end-offsets depot)]
    (loop []
      (cond
        (processed-past? cluster module-name topology depot-name targets) true
        (> (System/currentTimeMillis) deadline) false
        :else (do (Thread/sleep 20) (recur))))))

(defn- await-commit-applied!
  "The commit barrier that works on a real cluster (:sync-commits :applied).
   Waits until the indexer has committed every *triple-depot record appended
   so far, then, as long as commits or graph clears are still queued (they are
   applied in bounded slices over later microbatches), until they are not and
   the microbatch that applied the last slice has committed; and until the ns-indexer has committed the *namespace-depot
   records. The commit is durable before this runs, so a timeout or an error
   here only means visibility is unconfirmed: it is logged, and the commit
   still succeeds. Returns true when visibility was confirmed, false when not."
  [cluster {:keys [module-name timeout-ms pending-clears-qt]} pending-commits-qt
   triple-depot ns-depot triple-ops? ns-ops?]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)
        confirmed? (volatile! true)
        pending? (fn [qt] (and qt (pos? (long (rama/foreign-invoke-query qt)))))
        timed-out #(do (vreset! confirmed? false)
                       (log/warn "Commit appended, but not yet visible after" timeout-ms
                                 "ms; it will be applied, after this commit returns"))]
    (try
      (when triple-ops?
        (loop [saw-pending? false]
          (if-not (await-processed! cluster module-name "indexer" triple-depot "*triple-depot" deadline)
            (timed-out)
            (if (or (pending? pending-commits-qt) (pending? pending-clears-qt))
              (if (> (System/currentTimeMillis) deadline)
                (timed-out)
                (do (Thread/sleep 20) (recur true)))
              ;; A zero count is read on the commit-log task; the microbatch
              ;; that applied the last slice may not be exposed on every task
              ;; yet. One more offsets wait (the slice's wake-up record is
              ;; behind the end offsets now) means a later microbatch began,
              ;; so that one committed everywhere.
              (when (and saw-pending?
                         (not (await-processed! cluster module-name "indexer" triple-depot
                                                "*triple-depot" deadline)))
                (timed-out))))))
      (when (and ns-ops?
                 (not (await-processed! cluster module-name "ns-indexer" ns-depot "*namespace-depot" deadline)))
        (timed-out))
      (catch Exception e
        (vreset! confirmed? false)
        (log/warn e "Commit appended, but waiting for it to become visible failed;"
                  "it will be applied, possibly after this commit returns")))
    @confirmed?))

(definterface CommitVisibility
  (lastCommitVisible []))

(defn commit-visible?
  "Whether the last commit on `conn` (a RamaSail SailConnection, or a
   SailRepositoryConnection over one) was confirmed visible to queries by the
   commit barrier (`:sync-commits`): true, or false when the barrier timed out or
   failed (the commit is durable and will be applied). nil when no barrier ran:
   no commit yet, `:sync-commits` off, or not a RamaSail connection."
  [conn]
  (let [sc (if (instance? org.eclipse.rdf4j.repository.sail.SailRepositoryConnection conn)
             (.getSailConnection ^org.eclipse.rdf4j.repository.sail.SailRepositoryConnection conn)
             conn)]
    (when (instance? CommitVisibility sc)
      (.lastCommitVisible ^CommitVisibility sc))))

(defn- create-connection [parent-sail ipc triple-depot query-qt list-contexts-qt count-statements-qt
                          ns-depot get-ns-qt list-ns-qt
                          get-all-stats-qt get-global-stats-qt
                          timeout-ms sync-config write-config fallback semi-joins?]
  ;; Transaction buffers - operations are buffered until commit
  ;; sync-config: nil, or {:mode :record-count|:applied :module-name "..." :timeout-ms n
  ;;               :pending-clears-qt query-or-nil}
  ;; write-config: {:pending-commits-qt query-or-nil :chunk-size n}; the query exists
  ;; only on a module that accepts :commit records (see commit-depot-records)
  ;; fallback: :rdf4j or :error (see create-rama-sail)
  ;; semi-joins?: the module can run :semi-join plans (EXISTS, MINUS)
  ;; Statistics are fetched lazily on first query and cached for connection lifetime
  (let [pending-ops (atom [])  ;; Vector of [:add quad] or [:del quad] or [:clear-context quad]
        last-visible (atom nil) ;; see commit-visible?
        pending-ns-ops (atom [])  ;; Vector of namespace operations [:set-ns prefix iri], [:remove-ns prefix], [:clear-ns]
        stats-cache (atom nil) ;; Cached {:data {...} :fetched-at millis}
        stats-lock (Object.)  ;; Lock for thread-safe stats initialization
        stats-ttl-ms 10000    ;; Stats cache TTL: 10 seconds
        _metrics-init (metrics/inc-connections) ;; Track connection count for observability
        fetch-stats! (fn []
                       ;; Fetch statistics with TTL-based cache invalidation
                       ;; Double-checked locking pattern to avoid unnecessary synchronization
                       (let [cached @stats-cache
                             now (System/currentTimeMillis)
                             fresh? (and cached (< (- now (:fetched-at cached)) stats-ttl-ms))]
                         (if fresh?
                           (:data cached)
                           (locking stats-lock
                             ;; Re-check inside lock in case another thread refreshed
                             ;; Recompute `now` to avoid using stale timestamp from before lock acquisition
                             (let [cached @stats-cache
                                   now (System/currentTimeMillis)
                                   fresh? (and cached (< (- now (:fetched-at cached)) stats-ttl-ms))]
                               (if fresh?
                                 (:data cached)
                                 (try
                                   ;; Bounded by the query timeout: a hung stats topology
                                   ;; must not block every evaluating thread on stats-lock
                                   (let [pred-stats (invoke-query-with-timeout get-all-stats-qt timeout-ms)
                                         global-stats (invoke-query-with-timeout get-global-stats-qt timeout-ms)
                                         stats {:predicate-stats (or pred-stats {})
                                                :global-stats (or global-stats {})}]
                                     (reset! stats-cache {:data stats :fetched-at now})
                                     stats)
                                   (catch Exception e
                                     (log/warn "Failed to fetch statistics for cardinality estimation:" (.getMessage e))
                                     (let [empty-stats {:predicate-stats {} :global-stats {}}]
                                       (reset! stats-cache {:data empty-stats :fetched-at now})
                                       empty-stats)))))))))]
    (proxy [AbstractSailConnection CommitVisibility] [parent-sail]

      (lastCommitVisible [] @last-visible)

      (addStatementInternal [^Resource s ^IRI p ^Value o ^"[Lorg.eclipse.rdf4j.model.Resource;" contexts]
        ;; RDF4J semantics: If contexts array is empty, add to Default Graph (nil).
        ;; If not empty, add statement to EVERY context specified.
        ;; Operations are buffered until commit.
        ;; BNode IDs are preserved as-is — RDF4J generates unique IDs per ValueFactory.createBNode().
        (if (array-empty? contexts)
          (let [quad (ser/quad->tuple s p o nil)]
            (log/trace "Buffering add to default graph:" (pr-str quad))
            (swap! pending-ops conj [:add quad]))
          (doseq [c contexts]
            (let [quad (ser/quad->tuple s p o c)]
              (log/trace "Buffering add to context" (when c (val->str c)) ":" (pr-str quad))
              (swap! pending-ops conj [:add quad])))))

      (removeStatementsInternal [^Resource s ^IRI p ^Value o ^objects contexts]
        (let [s-str (when s (val->str s))
              p-str (when p (val->str p))
              o-str (when o (val->str o))
              ;; Helper: buffer pending add deletions for a given context pattern
              buffer-pending-deletions! (fn [c-str]
                                          (doseq [[_ quad] (find-matching-pending-adds @pending-ops s-str p-str o-str c-str)]
                                            (log/trace "Buffering remove for pending add:" (pr-str quad))
                                            (swap! pending-ops conj [:del quad])))
              ;; Helper: buffer committed statement deletions from iterator
              buffer-committed-deletions! (fn [^CloseableIteration iter]
                                            (try
                                              (while (.hasNext iter)
                                                (let [^Statement st (.next iter)
                                                      quad (ser/quad->tuple (.getSubject st) (.getPredicate st)
                                                                            (.getObject st) (.getContext st))]
                                                  (log/trace "Buffering remove:" (pr-str quad))
                                                  (swap! pending-ops conj [:del quad])))
                                              (finally (.close iter))))]
          (if (array-empty? contexts)
            ;; Wildcard context removal: Remove (s, p, o) from *all* graphs.
            (do
              (log/trace "Buffering remove with wildcard context")
              (buffer-pending-deletions! nil)
              (buffer-committed-deletions! (.getStatements ^AbstractSailConnection this s p o false (into-array Resource []))))
            ;; Specific contexts removal
            (if (and s p o)
              ;; All components specified - can buffer direct delete
              (doseq [c contexts]
                (let [quad (ser/quad->tuple s p o c)]
                  (log/trace "Buffering remove from context" (val->str c) ":" (pr-str quad))
                  (swap! pending-ops conj [:del quad])))
              ;; Some wildcards - must query to find matching statements for each context
              (doseq [c contexts]
                ;; A null entry in `contexts` means the DEFAULT graph, not "any graph":
                ;; map it to DEFAULT-CONTEXT-VAL. (nil is the wildcard in
                ;; matches-removal-pattern?, so passing nil here used to delete
                ;; matching pending adds from EVERY named graph.)
                (let [c-str (if c (val->str c) DEFAULT-CONTEXT-VAL)]
                  (log/trace "Removing with wildcards from context" c-str)
                  (buffer-pending-deletions! c-str))
                (buffer-committed-deletions! (.getStatements ^AbstractSailConnection this s p o false (into-array Resource [c]))))))))

      (evaluateInternal [^TupleExpr tuple-expr ^Dataset dataset ^BindingSet bindings include-inferred]
        ;; Helper to use RDF4J fallback strategy (goes through getStatementsInternal)
        (letfn [(reject-fallback! [reason]
                  (when (= :error fallback)
                    (throw (QueryEvaluationException.
                            (str "Query cannot run as a Rama plan and the SAIL was created with :fallback :error - "
                                 reason)))))
                (use-fallback-strategy []
                  ;; Evaluate a copy, as RDF4J's own SAIL connections do: the
                  ;; strategy rewrites the tree (Vars to constants), and the
                  ;; parser builds some nodes (StrLangDir, ...) on immutable lists.
                  (let [tuple-expr (triple-refs/pair-triple-refs (.clone ^TupleExpr tuple-expr))
                        _ (when (triple-refs/unpaired? tuple-expr)
                            ;; RDF4J would evaluate a leftover TripleRef as
                            ;; reification (rdf:Statement quads): silently empty
                            (throw (QueryEvaluationException.
                                    "RamaSail cannot evaluate a triple-term pattern whose triple term no other pattern binds")))
                        connection-ref this
                        triple-source (reify TripleSource
                                        (getStatements [_ s p o contexts]
                                          (.getStatements ^AbstractSailConnection connection-ref s p o include-inferred contexts))
                                        (getValueFactory [_] VF))
                        service-resolver (reify FederatedServiceResolver
                                           (getService [_ _service-url]
                                             (throw (UnsupportedOperationException. "SERVICE not supported"))))
                        ;; The factory hands its collection factory to the strategy:
                        ;; null unless set (RDF4J's own SAILs set theirs), and
                        ;; property paths, DISTINCT, ... need one.
                        ^DefaultEvaluationStrategyFactory factory
                        (doto (DefaultEvaluationStrategyFactory. service-resolver)
                          (.setCollectionFactory (reify Supplier (get [_] (DefaultCollectionFactory.)))))
                        ^EvaluationStrategy strategy (.createEvaluationStrategy factory dataset triple-source nil)
                        ;; Run RDF4J's optimizer pipeline first, as its own SAILs
                        ;; do. Besides join order and filter pushdown it folds
                        ;; FILTER(?g = <iri>) into a constant graph; unoptimized,
                        ;; GRAPH ?g { ?s :p* ?t } stays unbound inside the path and
                        ;; RDF4J's ZeroLengthPathIteration (it deduplicates nodes
                        ;; across graphs) drops zero-length matches (W3C pp35).
                        tuple-expr (.optimize strategy tuple-expr (EvaluationStatistics.) bindings)]
                    (-> strategy
                        (.precompile tuple-expr)
                        (.evaluate bindings))))]
          ;; Fallback cases handled by RDF4J's strategy over getStatementsInternal:
          ;; - pending ops: ensures read-your-own-writes
          ;; - a Dataset with FROM / FROM NAMED graphs: the Rama path has no
          ;;   dataset support and would silently query all graphs
          (if (or (seq @pending-ops)
                  (and dataset
                       (or (seq (.getDefaultGraphs dataset))
                           (seq (.getNamedGraphs dataset)))))
            (do
              (when (empty? @pending-ops)
                (reject-fallback! "FROM / FROM NAMED dataset"))
              (log/debug "Using fallback strategy due to"
                         (if (seq @pending-ops) "pending ops" "FROM/FROM NAMED dataset"))
              (metrics/with-fallback-timing
                (use-fallback-strategy)))
            ;; Wrap query evaluation with comprehensive error handling and metrics
            (errors/with-rama-error-handling "query-evaluation"
              (metrics/with-query-timing
                (try
                  ;; Fetch statistics for cardinality estimation
                  (let [start-ms (System/currentTimeMillis)
                        stats (fetch-stats!)
                        ;; Plan on a separate thread so pathological planning
                        ;; (e.g. very large join chains) is bounded by the query
                        ;; timeout instead of hanging the calling thread.
                        plan-future (future
                                      (binding [*predicate-stats* (:predicate-stats stats)
                                                *global-stats* (:global-stats stats)]
                                        ;; One plan-var-scope memo for compile + optimize
                                        ;; (both consult the cost model per join)
                                        (opt/with-scope-cache
                                          (let [plan (tuple-expr->plan (triple-refs/pair-triple-refs tuple-expr))
                                                ;; If initial bindings provided, substitute constants in plan
                                                plan-with-bindings (if (.isEmpty bindings)
                                                                     plan
                                                                     (apply-initial-bindings plan bindings))]
                                            (when (and (not semi-joins?) (pos? (opt/count-ops plan :semi-join)))
                                              (throw (UnsupportedOperationException.
                                                      "the module predates EXISTS and MINUS plans; update the module")))
                                            ;; Apply optimizations: filter pushdown and join reordering
                                            (optimize-plan plan-with-bindings)))))
                        plan (try
                               (let [res (deref plan-future timeout-ms ::planning-timeout)]
                                 (if (= res ::planning-timeout)
                                   (do (future-cancel plan-future)
                                       (throw (QueryInterruptedException.
                                               (str "Query planning exceeded timeout of " timeout-ms "ms"))))
                                   res))
                               (catch java.util.concurrent.ExecutionException e
                                 ;; Unwrap so UnsupportedOperationException from
                                 ;; compilation reaches the fallback catch below
                                 (throw (or (.getCause e) e))))
                        ;; Execution gets whatever budget planning left over
                        remaining-ms (max 1 (- timeout-ms (- (System/currentTimeMillis) start-ms)))]
                    ;; Warn about complex queries with insufficient timeout
                    (warn-complex-query plan remaining-ms)
                    (log/debug "Executing optimized Rama plan:" (pr-str plan))
                    (let [rama-results (invoke-query-with-timeout query-qt remaining-ms plan)
                          binding-sets (map ser/rama-result->binding-set rama-results)]
                      ;; Use lazy counting to avoid OOM on large result sets
                      ;; Count is logged when iteration is closed
                      (->counted-closeable-iteration binding-sets)))

                  (catch UnsupportedOperationException e
                    (reject-fallback! (.getMessage e))
                    ;; Fallback to RDF4J standard strategy for unsupported operators
                    (log/warn "Falling back to RDF4J evaluation strategy -" (.getMessage e))
                    (log/debug "Unsupported tuple expression:" (.getSimpleName (class tuple-expr)))
                    (metrics/inc-query-count "fallback")
                    (use-fallback-strategy))))))))

      (hasStatementInternal [^Resource s ^IRI p ^Value o include-inferred ^objects contexts]
        (let [s-str (when s (val->str s))
              p-str (when p (val->str p))
              o-str (when o (val->str o))
              contexts-empty? (array-empty? contexts)

              ;; Context strings for pattern matching against pending ops (deduplicated)
              ctx-strs (if contexts-empty?
                         [nil]  ;; wildcard - match any context
                         (distinct (map #(if % (val->str %) DEFAULT-CONTEXT-VAL) contexts)))

              ;; Compute net effect of pending ops (adds, dels, cleared-contexts)
              {:keys [adds dels cleared-contexts]} (compute-pending-net-state @pending-ops)

              ;; Check if any pending add matches the pattern
              pending-match? (some (fn [quad]
                                     (some #(matches-query-pattern? quad s-str p-str o-str %) ctx-strs))
                                   adds)]
          (if pending-match?
            true
            ;; No pending add matches — check committed state via Rama,
            ;; but exclude pending deletes and cleared contexts
            (let [s-val (if s (val->str s) "?s")
                  p-val (if p (val->str p) "?p")
                  o-val (if o (val->str o) "?o")
                  check-ctxs (if contexts-empty? [nil] (seq contexts))]
              (boolean
               (some (fn [c]
                       (let [actual-c-val (if (and contexts-empty? (nil? c))
                                            nil
                                            (if c (val->str c) DEFAULT-CONTEXT-VAL))]
                          ;; Skip entirely if this context was cleared
                         (when-not (and actual-c-val (contains? cleared-contexts actual-c-val))
                           (let [plan {:op :ask
                                       :sub-plan {:op :bgp
                                                  :pattern {:s s-val :p p-val :o o-val :c actual-c-val}}}
                                 results (invoke-query-with-timeout query-qt timeout-ms plan)]
                              ;; Filter out results that are in the pending delete set
                             (when (seq results)
                               (if (and s p o actual-c-val)
                                  ;; Fully bound INCLUDING context — check the exact quad
                                 (not (contains? dels [(val->str s) (val->str p) (val->str o) actual-c-val]))
                                  ;; Wildcard context or partially bound — the ASK may have
                                  ;; matched a quad in ANY graph, so enumerate the matches and
                                  ;; require one that survives pending deletes AND pending
                                  ;; context clears (read-your-own-writes for named graphs)
                                 (let [stmts (execute-bgp-query query-qt timeout-ms s p o actual-c-val s-val p-val o-val)
                                       live-stmts (remove (fn [st]
                                                            (let [quad (statement->quad st)]
                                                              (or (contains? dels quad)
                                                                  (contains? cleared-contexts (nth quad 3)))))
                                                          stmts)]
                                   (seq live-stmts))))))))
                     check-ctxs))))))

      (getStatementsInternal [^Resource s ^IRI p ^Value o include-inferred ^objects contexts]
        (let [s-val (if s (val->str s) "?s")
              p-val (if p (val->str p) "?p")
              o-val (if o (val->str o) "?o")
              s-str (when s (val->str s))
              p-str (when p (val->str p))
              o-str (when o (val->str o))

              ;; Get context strings for matching (deduplicated to avoid duplicate results)
              ctx-strs (if (array-empty? contexts)
                         [nil]  ;; wildcard - query all contexts
                         (distinct (map #(if % (val->str %) DEFAULT-CONTEXT-VAL) contexts)))

              ;; Compute net effect of pending ops (including cleared contexts)
              {:keys [adds dels cleared-contexts]} (compute-pending-net-state @pending-ops)

              ;; Get net adds that match the query pattern
              pending-add-stmts (for [quad adds
                                      ctx-str ctx-strs
                                      :when (matches-query-pattern? quad s-str p-str o-str ctx-str)]
                                  (quad->statement quad))

              ;; Query committed statements from Rama. ctx-strs is already
              ;; deduplicated ([nil] for the wildcard case), so an explicit
              ;; duplicate context — getStatements(s,p,o, g, g) — no longer
              ;; yields duplicate statements.
              committed-statements (mapcat (fn [c-str]
                                             (execute-bgp-query query-qt timeout-ms s p o
                                                                c-str s-val p-val o-val))
                                           ctx-strs)

              ;; Filter out committed statements from cleared contexts
              filtered-committed (if (empty? cleared-contexts)
                                   committed-statements
                                   (remove (fn [^Statement st]
                                             (let [ctx (.getContext st)
                                                   ctx-str (if ctx (val->str ctx) DEFAULT-CONTEXT-VAL)]
                                               (contains? cleared-contexts ctx-str)))
                                           committed-statements))

              ;; Merge pending ops with committed statements
              all-statements (merge-pending-with-committed filtered-committed dels pending-add-stmts)]
          (->closeable-iteration all-statements)))

      (closeInternal []
        (metrics/dec-connections))
      (startTransactionInternal []
        (log/debug "Starting transaction - clearing buffers")
        (reset! pending-ops [])
        (reset! pending-ns-ops []))
      (commitInternal []
        (let [raw-ops @pending-ops
              ns-ops @pending-ns-ops
              ;; Deduplicate: cancel out matching add/del pairs before sending to depot.
              ;; Within a single Rama microbatch, a :del cannot see state changes from a
              ;; :add in the same batch (they process at different DAG levels in <<cond).
              ;; By computing the net effect, we avoid sending self-canceling operations
              ;; that would leave orphaned index entries.
              ops (compute-commit-ops raw-ops)
              op-count (count ops)
              ns-op-count (count ns-ops)
              committed-triple-ops (atom 0)
              committed-ns-ops (atom 0)
              ;; Capture transaction time once for all operations in this commit
              ;; This ensures atomicity: all ops in a transaction share the same timestamp
              tx-time (System/currentTimeMillis)]
          (log/debug "Committing transaction with" op-count "net triple ops (from" (count raw-ops) "raw) and" ns-op-count "namespace ops at tx-time" tx-time)
          (reset! last-visible nil)

          ;; Commit triple operations with tracking for partial failure diagnosis.
          ;; Stamps come from assign-commit-tx-times: bounded clear/add epochs,
          ;; NOT one millisecond per op (which future-dated bulk commits so that a
          ;; later CLEAR/DROP skipped most of their quads). With commit records a
          ;; commit of up to :chunk-size ops is ONE append: all-or-nothing, and one
          ;; round trip instead of one per op.
          (when (pos? op-count)
            (errors/with-transaction-error-handling "triple-commit" committed-triple-ops op-count
              (doseq [record (commit-depot-records (assign-commit-tx-times ops tx-time)
                                                   (some? (:pending-commits-qt write-config))
                                                   (:chunk-size write-config))]
                (rama/foreign-append! triple-depot record)
                (swap! committed-triple-ops + (record-op-count record)))))
          ;; :record-count mode (in-process cluster): ALWAYS wait for microbatch
          ;; processing to complete. Even with 0 triple ops, we must sync to
          ;; ensure any pending microbatches
          ;; from previous commits (e.g., other SAIL instances) are fully visible.
          ;; Without this barrier, list-contexts may see stale PState data.
          ;;
          ;; wait-for-microbatch-processed-count counts DEPOT RECORDS processed
          ;; since topology start. The exact barrier target is therefore the sum
          ;; of the depot partitions' end-offsets — everything appended so far,
          ;; by this SAIL instance or any other client. No shared counter needed.
          ;;
          ;; Queued commits and graph clears are applied in bounded slices over
          ;; several microbatches, and the indexer appends a wake-up record per
          ;; slice, so repeat the barrier until neither is pending.
          (when (= :record-count (:mode sync-config))
            (let [module-name (:module-name sync-config)
                  num-partitions (:num-partitions (rama/foreign-object-info triple-depot))
                  wait-fn (requiring-resolve 'com.rpl.rama.test/wait-for-microbatch-processed-count)
                  pending? (fn [qt] (and qt (pos? (invoke-query-with-timeout qt timeout-ms))))]
              (loop []
                (wait-fn ipc module-name "indexer"
                         (reduce + (for [part (range num-partitions)]
                                     (:end-offset (rama/foreign-depot-partition-info triple-depot part)))))
                (when (or (pending? (:pending-commits-qt write-config))
                          (pending? (:pending-clears-qt sync-config)))
                  (Thread/sleep 20)
                  (recur)))))

          ;; Commit namespace operations with tracking
          (when (pos? ns-op-count)
            (errors/with-transaction-error-handling "namespace-commit" committed-ns-ops ns-op-count
              (doseq [op ns-ops]
                (rama/foreign-append! ns-depot op)
                (swap! committed-ns-ops inc))))
          ;; :record-count mode: ALWAYS wait for ns-indexer too (same reasoning as indexer above)
          (when (and (= :record-count (:mode sync-config)) (pos? ns-op-count))
            (let [module-name (:module-name sync-config)
                  num-partitions (:num-partitions (rama/foreign-object-info ns-depot))
                  total (reduce + (for [part (range num-partitions)]
                                    (:end-offset (rama/foreign-depot-partition-info ns-depot part))))
                  wait-fn (requiring-resolve 'com.rpl.rama.test/wait-for-microbatch-processed-count)]
              (log/debug "Sync mode: waiting for ns-indexer record count" total)
              (wait-fn ipc module-name "ns-indexer" total)))

          (when (= :record-count (:mode sync-config))
            (reset! last-visible true))

          ;; Cluster-safe barrier: only when this commit appended something
          ;; (a commit that changed nothing has nothing to read back).
          (when (= :applied (:mode sync-config))
            (reset! last-visible
                    (if (or (pos? op-count) (pos? ns-op-count))
                      (await-commit-applied! ipc sync-config (:pending-commits-qt write-config)
                                             triple-depot ns-depot (pos? op-count) (pos? ns-op-count))
                      true)))

          ;; Only clear buffers after successful commit
          (reset! pending-ops [])
          (reset! pending-ns-ops [])

          ;; Record transaction metrics
          (metrics/inc-transaction-count "commit")
          (let [add-count (count (filter #(= :add (first %)) ops))
                del-count (count (filter #(= :del (first %)) ops))]
            (when (pos? add-count) (metrics/record-transaction-ops :add add-count))
            (when (pos? del-count) (metrics/record-transaction-ops :del del-count)))

          (log/debug "Transaction committed:" @committed-triple-ops "triple ops," @committed-ns-ops "namespace ops")))
      (rollbackInternal []
        (let [op-count (count @pending-ops)
              ns-op-count (count @pending-ns-ops)]
          (log/debug "Rolling back transaction - discarding" op-count "triple ops and" ns-op-count "namespace ops")
          (metrics/inc-transaction-count "rollback")
          (reset! pending-ops [])
          (reset! pending-ns-ops [])))
      (sizeInternal [^objects contexts]
        ;; Return the number of statements in the specified contexts
        ;; Optimization: Use count topology when no pending ops (avoids full scan)
        (with-sail-error-handling "sizeInternal" -1
          #(cond
             ;; Fast path 1: All contexts + no pending ops → read from $$global-stats
             ;; Uses the incrementally maintained :total-triples counter instead of
             ;; scanning all of $$spoc across every partition via count-statements.
             (and (array-empty? contexts) (empty? @pending-ops))
             (let [stats (invoke-query-with-timeout get-global-stats-qt timeout-ms)]
               (or (:total-triples stats) 0))

             ;; Fast path 2: Specific contexts + no pending ops
             ;; Sum counts for each context using the count topology
             ;; CRITICAL: Deduplicate contexts to avoid double-counting if caller passes duplicates
             (and (not (array-empty? contexts)) (empty? @pending-ops))
             (let [unique-ctx-strs (distinct (map (fn [ctx] (if ctx (val->str ctx) DEFAULT-CONTEXT-VAL)) contexts))]
               (reduce + 0
                       (for [ctx-str unique-ctx-strs]
                         (or (invoke-query-with-timeout count-statements-qt timeout-ms ctx-str) 0))))

             ;; Slow path: pending ops require iteration to properly merge
             ;; pending state with committed data
             :else
             (let [^CloseableIteration iter (.getStatements ^AbstractSailConnection this nil nil nil false contexts)]
               (try
                 (loop [cnt 0]
                   (if (.hasNext iter)
                     (do (.next iter) (recur (inc cnt)))
                     cnt))
                 (finally (.close iter)))))))
      (getNamespacesInternal []
        ;; Return an iteration over all namespace prefix->IRI mappings
        ;; Must include both committed namespaces AND pending (uncommitted) operations
        (with-sail-error-handling "getNamespacesInternal" (->empty-iteration)
          #(let [;; Get committed namespaces from Rama
                 committed-ns (or (invoke-query-with-timeout list-ns-qt timeout-ms) {})
                 ;; Apply pending operations to get effective namespace state
                 ;; Process in order: set overwrites, remove deletes, clear removes all
                 effective-ns (reduce
                               (fn [ns-map [op & args]]
                                 (case op
                                   :set-ns (let [[prefix iri] args]
                                             (assoc ns-map prefix iri))
                                   :remove-ns (let [[prefix] args]
                                                (dissoc ns-map prefix))
                                   :clear-ns {}
                                   ns-map))
                               committed-ns
                               @pending-ns-ops)
                 ;; Convert to Namespace objects
                 namespaces (map (fn [[prefix iri]]
                                   (SimpleNamespace. prefix iri))
                                 effective-ns)]
             (->closeable-iteration namespaces))))

      (getNamespaceInternal [^String prefix]
        ;; Return the namespace IRI for the given prefix, or nil if not found
        ;; Must consider pending operations
        (with-sail-error-handling (str "getNamespaceInternal(" prefix ")") nil
          #(let [;; Check pending operations first (most recent wins)
                 pending-result (reduce
                                 (fn [_result [op & args]]
                                   (case op
                                     :set-ns (let [[p iri] args]
                                               (if (= p prefix)
                                                 (reduced iri)
                                                 nil))
                                     :remove-ns (let [[p] args]
                                                  (if (= p prefix)
                                                    (reduced ::removed)
                                                    nil))
                                     :clear-ns (reduced ::removed)
                                     nil))
                                 nil
                                 (reverse @pending-ns-ops))]  ;; reverse to get most recent first
             (cond
               (= pending-result ::removed) nil
               (some? pending-result) pending-result
               :else (invoke-query-with-timeout get-ns-qt timeout-ms prefix)))))

      (setNamespaceInternal [^String prefix ^String name]
        ;; Buffer the namespace set operation until commit
        (log/trace "Buffering set namespace:" prefix "->" name)
        (swap! pending-ns-ops conj [:set-ns prefix name]))

      (removeNamespaceInternal [^String prefix]
        ;; Buffer the namespace remove operation until commit
        (log/trace "Buffering remove namespace:" prefix)
        (swap! pending-ns-ops conj [:remove-ns prefix]))

      (clearNamespacesInternal []
        ;; Clear all namespaces by removing each one individually
        ;; This ensures all partitions are cleared (since clear-ns only goes to one task)
        (log/trace "Clearing all namespaces")
        (with-sail-error-handling "clearNamespacesInternal" nil
          #(let [^CloseableIteration ns-iter (.getNamespaces ^AbstractSailConnection this)]
             (try
               (while (.hasNext ns-iter)
                 (let [^Namespace ns (.next ns-iter)]
                   (swap! pending-ns-ops conj [:remove-ns (.getPrefix ns)])))
               (finally (.close ns-iter))))))

      (getContextIDsInternal []
        ;; Return an iteration over all context IDs (named graphs) in the store
        ;; Excludes the default graph (which has no explicit context ID in RDF4J)
        ;; Must include both committed contexts AND pending (uncommitted) operations
        (with-sail-error-handling "getContextIDsInternal" (->empty-iteration)
          #(let [;; Get committed contexts from Rama
                 committed-contexts (or (invoke-query-with-timeout list-contexts-qt timeout-ms) #{})
                 ;; Use compute-pending-net-state for consistent net-visible model.
                 {:keys [adds dels cleared-contexts]} (compute-pending-net-state @pending-ops)
                 ;; Group net-visible adds/dels by context
                 contexts-with-adds (into #{} (map (fn [[_s _p _o ctx]] ctx) adds))
                 committed-set (set committed-contexts)
                 ;; For committed contexts with pending dels, check if ALL quads are deleted.
                 ;; If a context has pending dels, verify at least one committed quad survives.
                 verified-committed
                 (if (empty? dels)
                   committed-set
                   (into #{}
                         (filter
                          (fn [ctx]
                            (if (contains? contexts-with-adds ctx)
                              true
                              (let [plan {:op :bgp :pattern {:s "?s" :p "?p" :o "?o" :c ctx}}
                                    committed-quads (invoke-query-with-timeout query-qt timeout-ms plan)]
                                (some (fn [binding]
                                        (not (contains? dels [(get binding "?s") (get binding "?p")
                                                              (get binding "?o") ctx])))
                                      committed-quads)))))
                         committed-set))
                 ;; Build result: committed contexts (minus cleared) + pending-add contexts
                 result-contexts (-> verified-committed
                                     ;; Remove fully cleared contexts (unless they have new adds)
                                     (as-> s (reduce (fn [acc ctx]
                                                       (if (and (contains? cleared-contexts ctx)
                                                                (not (contains? contexts-with-adds ctx)))
                                                         (disj acc ctx)
                                                         acc))
                                                     s cleared-contexts))
                                     ;; Add contexts that have pending adds
                                     (into contexts-with-adds))
                 ;; Exclude default context
                 final-contexts (disj result-contexts DEFAULT-CONTEXT-VAL)
                 ;; Convert to RDF4J Resources
                 resources (->> final-contexts
                                (map str->val)
                                (filter some?))]
             (->closeable-iteration resources))))
      (clearInternal [^objects contexts]
        (let [contexts-to-clear (if (array-empty? contexts)
                                  ;; No contexts specified - clear ALL contexts
                                  ;; CRITICAL: Must include both committed AND pending-only contexts.
                                  ;; A pending-only context is one created in this transaction (has adds
                                  ;; but not yet committed). If we only clear committed contexts, pending
                                  ;; data in new contexts would survive the clear() call.
                                  ;; Use compute-pending-net-state for NET-VISIBLE adds (not raw :add ops)
                                  ;; to avoid queueing unnecessary clears for canceled adds.
                                  (do
                                    (log/info "Buffering clear for all contexts")
                                    (let [committed (or (invoke-query-with-timeout list-contexts-qt timeout-ms) #{})
                                          committed-set (set committed)
                                          ;; Use net-visible adds from compute-pending-net-state
                                          {:keys [adds]} (compute-pending-net-state @pending-ops)
                                          ;; Extract pending-only contexts: those with net-visible adds not in committed
                                          pending-only (->> adds
                                                            (map (fn [[_s _p _o ctx]] ctx))
                                                            (remove (fn [ctx] (contains? committed-set ctx)))
                                                            set)]
                                      (set/union committed-set pending-only)))
                                  ;; Specific contexts - convert to canonical strings
                                  (do
                                    (log/info "Buffering clear for specific contexts:" (pr-str (seq contexts)))
                                    (set (map (fn [ctx] (if ctx (val->str ctx) DEFAULT-CONTEXT-VAL)) contexts))))]
          (doseq [ctx contexts-to-clear]
            (log/debug "Buffering clear-context:" ctx)
            (swap! pending-ops conj [:clear-context [nil nil nil ctx]])))))))

(def ^:private supported-isolation-levels
  "The isolation levels RamaSail provides. A transaction's operations are
   buffered on its connection until commit, so no other transaction ever sees
   uncommitted data: READ_COMMITTED, and the weaker levels with it.

   Not SNAPSHOT_READ, SNAPSHOT or SERIALIZABLE: there is no snapshot of the
   store and no conflict detection. A query reads the live indices, so it can
   observe a commit that lands while it runs, including part of one (a commit
   is applied over one or more microbatches, and tasks expose a microbatch at
   slightly different times), and two transactions that read then write the
   same data both succeed. AbstractSail's defaults advertised SERIALIZABLE,
   which RDF4J's SailIsolationLevelTest shows this store does not provide."
  [IsolationLevels/NONE IsolationLevels/READ_UNCOMMITTED IsolationLevels/READ_COMMITTED])

(defn create-rama-sail
  "Create a RamaSail backed by a Rama module.
   Options:
     :query-timeout-ms - Query timeout in milliseconds (default: 60000)
     :sync-commits     - Make commit return only once its changes are visible to
                         queries (read-your-own-writes). Values:
                           false    - return as soon as the ops are appended
                                      (default; visible a microbatch later)
                           true     - :record-count on an in-process cluster,
                                      :applied otherwise
                           :applied - wait until the indexers have committed
                                      the commit's depot records
                                      (rama/microbatch-depot-info); works on a
                                      real cluster. Also waits out queued
                                      commits and graph clears, so on a busy
                                      store it waits for other writers too.
                           :record-count - wait for the indexer's processed
                                      record count (com.rpl.rama.test; in-process
                                      cluster only, cheapest; used by the tests)
     :sync-timeout-ms  - Longest a commit waits in :applied mode (default: the
                         query timeout). The commit is durable by then; on a
                         timeout it returns anyway and logs a warning.
     :commit-chunk-size - Most ops per :commit depot record (default 5000). A
                         commit up to this size is one record, appended
                         all-or-nothing; a larger one is split.
     :fallback         - What to do with a query that cannot run as a Rama plan (an
                         unsupported operator, or FROM / FROM NAMED):
                           :rdf4j - evaluate it with RDF4J, one store round trip per
                                    pattern and binding (default)
                           :error - throw QueryEvaluationException, so that tests
                                    and benchmarks notice it
                         A transaction with uncommitted changes always reads
                         through RDF4J's evaluation, to see its own writes.
   A commit is sent as :commit records when the module has the
   \"pending-commit-count\" query topology, and as one record per op otherwise
   (a module that predates commit records would drop them)."
  ([ipc module-name]
   (create-rama-sail ipc module-name {}))
  ([ipc module-name {:keys [query-timeout-ms sync-commits sync-timeout-ms commit-chunk-size fallback]
                     :or {query-timeout-ms DEFAULT-QUERY-TIMEOUT-MS
                          sync-commits false
                          commit-chunk-size DEFAULT-COMMIT-CHUNK-SIZE
                          fallback :rdf4j}}]
   {:pre [(some? ipc)
          (contains? #{false nil true :applied :record-count} sync-commits)
          (or (nil? sync-timeout-ms) (and (number? sync-timeout-ms) (pos? sync-timeout-ms)))
          (and (string? module-name) (not (str/blank? module-name)))
          (and (number? query-timeout-ms) (pos? query-timeout-ms))
          (pos-int? commit-chunk-size)
          (contains? #{:rdf4j :error} fallback)]}
   (let [sync-mode (case sync-commits
                     (false nil) nil
                     true (if (instance? InProcessCluster ipc) :record-count :applied)
                     sync-commits)
         _ (log/info "Creating RamaSail for module:" module-name "with timeout:" query-timeout-ms "ms"
                     (str "(sync-commits " (if sync-mode (name sync-mode) "disabled") ")"))
         depot               (rama/foreign-depot ipc module-name "*triple-depot")
         qt                  (rama/foreign-query ipc module-name "execute-plan")
         list-contexts-qt    (rama/foreign-query ipc module-name "list-contexts")
         count-statements-qt (rama/foreign-query ipc module-name "count-statements")
         ;; Statistics queries for cardinality estimation
         get-all-stats-qt    (rama/foreign-query ipc module-name "get-all-predicate-stats")
         get-global-stats-qt (rama/foreign-query ipc module-name "get-global-stats")
         ;; Namespace operations
         ns-depot            (rama/foreign-depot ipc module-name "*namespace-depot")
         get-ns-qt           (rama/foreign-query ipc module-name "get-namespace")
         list-ns-qt          (rama/foreign-query ipc module-name "list-namespaces")
         ;; Sync config (see :sync-commits). :record-count derives its target
         ;; from depot end-offsets at commit time (see commitInternal); :applied
         ;; compares them with rama/microbatch-depot-info. Neither needs
         ;; cross-instance counters.
         sync-config (when sync-mode
                       {:mode sync-mode
                        :module-name module-name
                        :timeout-ms (or sync-timeout-ms query-timeout-ms)
                        ;; absent on a module older than bounded graph clears
                        :pending-clears-qt (try (rama/foreign-query ipc module-name "pending-clear-count")
                                                (catch Exception _ nil))})
         write-config {:pending-commits-qt (try (rama/foreign-query ipc module-name "pending-commit-count")
                                                (catch Exception _ nil))
                       :chunk-size commit-chunk-size}
         ;; an older module would answer a :semi-join plan with no rows
         semi-joins? (try (some? (rama/foreign-query ipc module-name "semi-join"))
                          (catch Exception _ false))]
     (when-not semi-joins?
       (log/warn "Module" module-name "cannot run EXISTS and MINUS; evaluating them with RDF4J,"
                 "one round trip per row. Update the module."))
     (when-not (:pending-commits-qt write-config)
       (log/warn "Module" module-name "does not accept :commit records; committing one depot"
                 "record per op (not atomic, one round trip per op). Update the module."))
     (proxy [AbstractSail] []
       (getConnectionInternal []
         (log/debug "Opening new SAIL connection")
         (create-connection this ipc depot qt list-contexts-qt count-statements-qt
                            ns-depot get-ns-qt list-ns-qt
                            get-all-stats-qt get-global-stats-qt
                            query-timeout-ms sync-config write-config fallback semi-joins?))
       (isWritable [] true)
       ;; begin() with a stronger level (SNAPSHOT_READ, SNAPSHOT, SERIALIZABLE)
       ;; now fails instead of silently running with weaker guarantees.
       (getSupportedIsolationLevels [] supported-isolation-levels)
       (getDefaultIsolationLevel [] IsolationLevels/READ_COMMITTED)
       (getValueFactory [] VF)
       (shutDownInternal []
         (log/info "Shutting down RamaSail")
         nil)))))

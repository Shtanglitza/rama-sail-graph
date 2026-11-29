(ns rama-sail.module.indexer
  "Composable building blocks for the RDF indexer microbatch topology.
   Declares PStates and ETL sources for quad storage, statistics, and materialized views.
   Use these functions from within a defmodule body to set up the core RDF indexing pipeline."
  (:use [com.rpl.rama]
        [com.rpl.rama.path])
  (:require [clojure.tools.logging :as log]
            [com.rpl.rama.ops :as ops]
            [rama-sail.query.helpers :as qh]))

(def ^{:doc "RDF type predicate IRI"} RDF-TYPE-PREDICATE qh/RDF-TYPE-PREDICATE)

(defn dec-floor-zero
  "Decrement a value but never go below zero. Guards against negative statistics
   under edge cases like out-of-order delivery or double-delete."
  [n]
  (max 0 (dec (or n 0))))

(defn inc-or-init
  "Increment a possibly-nil counter (nil counts as 0). Used with termval to
   write a counter whose previous value was already read by a local-select> —
   (term inc) would re-read from RocksDB a value we already hold."
  [n]
  (inc (or n 0)))

(defn new-subject?
  "True when a quad becoming visible belongs to a subject with no prior triples."
  [becoming-visible subj-existed]
  (boolean (and becoming-visible (not subj-existed))))

(defn nil-or-zero?
  "True for nil or 0 — a predicate-stats :count in this state means the
   predicate is (re)appearing."
  [n]
  (or (nil? n) (zero? n)))

;; --- Empty Container Cleanup ---
;; After deleting an element from a nested map structure, empty containers
;; should be removed to prevent memory growth over time.

;; Helper: Generic traversal for indices structured as Level1 -> Level2 -> Level3 -> Set<Level4>
;; Used for $$spoc, $$posc, $$ospc.
(deframaop scan-3-levels-index [*k1 *k2 *k3 *k4 *pstate]
		;; 2. Conditional Logic: Traverse based on which keys are known (non-nil)
  (<<cond
		;; Case A: All keys known (Exact Quad check)
   (case> (and> *k2 *k3 *k4))
   (local-select> [(keypath *k1 *k2 *k3 *k4)] *pstate :> *exists?)
		;; Emit only if exists
   (filter> *exists?)
   (:> *k1 *k2 *k3 *k4)

		;; Case B: k4 is wildcard (Find all C for specific S,P,O)
   (case> (and> *k2 *k3 (nil? *k4)))
   (local-select> [(keypath *k1 *k2 *k3) ALL] *pstate {:allow-yield? true} :> *out4)
   (:> *k1 *k2 *k3 *out4)

		;; Case C: k3, k4 are wildcards (Find all O,C for specific S,P)
   (case> (and> *k2 (nil? *k3) (nil? *k4)))
   (local-select>
    [*k1 *k2 ALL (collect-one FIRST) LAST ALL] *pstate {:allow-yield? true}
    :> [*out3 *out4])
   (:> *k1 *k2 *out3 *out4)

		;; Case C1: k2 is wildcard, k4 known, k3 known (Find all P for specific S,O,C)
   (case> (and> (nil? *k2) *k3 *k4))
   (local-select>
    [(keypath *k1) ALL
     (selected? LAST *k3 ALL (pred= *k4)) FIRST] *pstate {:allow-yield? true}
    :> *out2)
   (:> *k1 *out2 *k3 *k4)

		;; Case C2: k3 is wildcard, k2 known, k4 known (Find all O for specific S,P,C)
   (case> (and> *k2 (nil? *k3) *k4))
   (local-select>
    [(keypath *k1 *k2) ALL
     (selected? LAST ALL (pred= *k4)) FIRST] *pstate {:allow-yield? true}
    :> *out3)
   (:> *k1 *k2 *out3 *k4)

		; Case C3: k2 and k4 are wildcards, k3 known (Find all P for specific S,O)
   (case> (and> (nil? *k2) *k3 (nil? *k4)))
   (local-select>
    [(keypath *k1) ALL (collect-one FIRST) LAST (keypath *k3) ALL] *pstate {:allow-yield? true}
    :> [*out2 *out4])
   (:> *k1 *out2 *k3 *out4)

		;; Case C4: k2 and k3 are wildcards, k4 known (Find all P,O for specific S,C)
   (case> (and> (nil? *k2) (nil? *k3) *k4))
   (local-select>
    [(keypath *k1) ALL
     (collect-one FIRST) LAST ALL (selected? LAST ALL #{*k4}) FIRST] *pstate {:allow-yield? true}
    :> [*out2 *out3])
   (:> *k1 *out2 *out3 *k4)

		;; Case D: k2, k3, k4 wildcards (Find all P,O,C for specific S)
   (default>)
   (local-select>
    [(keypath *k1) ALL
     (collect-one FIRST) LAST ALL (collect-one FIRST) LAST ALL] *pstate {:allow-yield? true}
    :> [*out2 *out3 *out4])
   (:> *k1 *out2 *out3 *out4)))

;; --- Limited scans ---
;; A LIMIT without ORDER BY needs any N matching quads, but scan-3-levels-index
;; emits every quad under the bound keys. These read in key order and stop once
;; they have emitted at least `limit` quads (or run out of quads), so the work
;; grows with the limit instead of with the data.

(deframaop next-index-key
  "Emits the first key after `after` (from the start when nil) of the
   subindexed map under (keypath k1), or of the partition's top level when k1
   is nil. Emits nothing when there is none."
  [*k1 *after *pstate]
  (<<cond
   (case> (and> (nil? *k1) (nil? *after)))
   (local-select> [(sorted-map-range-from-start 1) MAP-KEYS] *pstate :> *next)
   (:> *next)

   (case> (nil? *k1))
   (local-select> [(sorted-map-range-from *after {:max-amt 1 :inclusive? false}) MAP-KEYS] *pstate :> *next)
   (:> *next)

   (case> (nil? *after))
   (local-select> [(keypath *k1) (sorted-map-range-from-start 1) MAP-KEYS] *pstate :> *next)
   (:> *next)

   (default>)
   (local-select> [(keypath *k1) (sorted-map-range-from *after {:max-amt 1 :inclusive? false}) MAP-KEYS]
                  *pstate :> *next)
   (:> *next)))

(deframaop scan-level-2-limited
  "Quads under (keypath k1) of a Level1 -> Level2 -> Level3 -> Set<Level4> index,
   in key order, until at least `limit` are emitted. One Level2 key per loop
   iteration, reading at most the quads still needed under it."
  [*k1 *pstate *limit]
  (loop<- [*after nil *remaining *limit :> *k2 *entries]
          (next-index-key *k1 *after *pstate :> *k2)
          (local-select> [(keypath *k1 *k2) (sorted-map-range-from-start *remaining)
                          (subselect ALL (collect-one FIRST) LAST (sorted-set-range-from-start *remaining) ALL)]
                         *pstate {:allow-yield? true} :> *entries)
          (:> *k2 *entries)
          (count *entries :> *n)
          (<<if (< *n *remaining)
                (continue> *k2 (- *remaining *n))
                (else>)
                (identity nil)))
  (ops/explode *entries :> [*k3 *k4])
  (:> *k2 *k3 *k4))

(deframaop scan-index-limited
  "Like scan-3-levels-index, but emits at least min(limit, matches) quads and,
   when only k1 is known, or k1 and the next keys in order, reads about that
   many index entries instead of all matches. Patterns with a gap (a known key
   below an unknown one) fall back to the full scan."
  [*k1 *k2 *k3 *k4 *pstate *limit]
  (<<cond
   (case> (and> *k2 *k3 (nil? *k4)))
   (local-select> [(keypath *k1 *k2 *k3) (sorted-set-range-from-start *limit) ALL] *pstate :> *out4)
   (:> *k1 *k2 *k3 *out4)

   (case> (and> *k2 (nil? *k3) (nil? *k4)))
   (local-select> [(keypath *k1 *k2) (sorted-map-range-from-start *limit)
                   ALL (collect-one FIRST) LAST (sorted-set-range-from-start *limit) ALL]
                  *pstate {:allow-yield? true} :> [*out3 *out4])
   (:> *k1 *k2 *out3 *out4)

   (case> (and> (nil? *k2) (nil? *k3) (nil? *k4)))
   (scan-level-2-limited *k1 *pstate *limit :> *out2 *out3 *out4)
   (:> *k1 *out2 *out3 *out4)

   (default>)
   (scan-3-levels-index *k1 *k2 *k3 *k4 *pstate :> *out1 *out2 *out3 *out4)
   (:> *out1 *out2 *out3 *out4)))

(deframaop scan-all-limited
  "Every quad of the index partition on this task, in key order, until at
   least `limit` are emitted. One Level1 key per loop iteration."
  [*pstate *limit]
  (loop<- [*after nil *remaining *limit :> *k1 *entries]
          (next-index-key nil *after *pstate :> *k1)
          (local-select> [(keypath *k1) (sorted-map-range-from-start *remaining)
                          (subselect ALL (collect-one FIRST) LAST (sorted-map-range-from-start *remaining)
                                     ALL (collect-one FIRST) LAST (sorted-set-range-from-start *remaining) ALL)]
                         *pstate {:allow-yield? true} :> *entries)
          (:> *k1 *entries)
          (count *entries :> *n)
          (<<if (< *n *remaining)
                (continue> *k1 (- *remaining *n))
                (else>)
                (identity nil)))
  (ops/explode *entries :> [*k2 *k3 *k4])
  (:> *k1 *k2 *k3 *k4))

(defn declare-rdf-index-pstates
  "Declares all core RDF index and statistics PStates on microbatch topology `mb`.
   Call from within a defmodule body after creating the microbatch topology."
  [mb]
  ;; Quad indices: S->P->O->Set<C>, P->O->S->Set<C>, O->S->P->Set<C>, C->S->P->Set<O>
  (declare-pstate mb $$spoc {String (map-schema String (map-schema String (set-schema String {:subindex? true}) {:subindex? true}) {:subindex? true})})
  (declare-pstate mb $$posc {String (map-schema String (map-schema String (set-schema String {:subindex? true}) {:subindex? true}) {:subindex? true})})
  (declare-pstate mb $$ospc {String (map-schema String (map-schema String (set-schema String {:subindex? true}) {:subindex? true}) {:subindex? true})})
  (declare-pstate mb $$cspo {String (map-schema String (map-schema String (set-schema String {:subindex? true}) {:subindex? true}) {:subindex? true})})
  ;; Per-predicate statistics for selectivity estimation
  (declare-pstate mb $$predicate-stats {String (fixed-keys-schema
                                                {:count Long
                                                 :distinct-subjects Long
                                                 :distinct-objects Long})})
  ;; Global statistics for overall cardinality estimation (single partition on task 0)
  (declare-pstate mb $$global-stats (fixed-keys-schema
                                     {:total-triples Long
                                      :total-predicates Long
                                      :total-subjects Long})
                  {:global? true})
  ;; Accurate distinct tracking: pred -> subject/object -> count
  (declare-pstate mb $$pred-subj-count {String (map-schema String Long {:subindex? true})})
  (declare-pstate mb $$pred-obj-count {String (map-schema String Long {:subindex? true})})
  ;; Materialized views for type-based queries
  (declare-pstate mb $$type-subjects {String (set-schema String {:subindex? true})})
  (declare-pstate mb $$subject-types {String (set-schema String {:subindex? true})})
  ;; Context-aware cardinality tracking for type views
  (declare-pstate mb $$type-subject-count {String (map-schema String Long {:subindex? true})})
  (declare-pstate mb $$subject-type-count {String (map-schema String Long {:subindex? true})})
  ;; Commits waiting to be applied, in arrival order: seq -> {:ops [quad-op ...], :pos next op}.
  ;; All on the task of the commit-log depot partition; empty when idle.
  (declare-pstate mb $$commit-queue {Long (fixed-keys-schema {:ops Object :pos Long})})
  ;; Last stamp given to a queued commit's ops (see stamp-commit-ops). Used on
  ;; the commit-log task only; never goes back.
  (declare-pstate mb $$commit-clock Long {:initial-value 0})
  ;; Runtime settings from [:config ...] records, the same on every task: option -> value
  (declare-pstate mb $$indexer-config {clojure.lang.Keyword Long})
  ;; Graph clears in progress: c -> {:tx clear tx-time, :cursor last subject cleared}.
  ;; Lives on the graph's task (where $$cspo holds the graph); empty when idle.
  (declare-pstate mb $$pending-clears {String (fixed-keys-schema {:tx Long :cursor String})})
  ;; Temporal tracking: s -> p -> o -> c -> tx-time
  (declare-pstate mb $$quad-tx-time {String (map-schema String (map-schema String (map-schema String Long {:subindex? true}) {:subindex? true}) {:subindex? true})}))

;; --- Depot record validation ---

(defn valid-quad-op?
  "True for one quad operation: `[op [s p o c]]` or `[op [s p o c] tx-time]`
   with op :add or :del and four string terms, or op :clear-context and a
   string graph in the fourth position; tx-time is an integer or nil."
  [record]
  (and (sequential? record)
       (<= 2 (count record) 3)
       (let [[op quad tx-time] record]
         (and (sequential? quad)
              (= 4 (count quad))
              (or (nil? tx-time) (integer? tx-time))
              (case op
                (:add :del) (every? string? quad)
                :clear-context (string? (nth quad 3))
                false)))))

(def max-commit-ops
  "Most quad operations the indexer accepts in one :commit record. Queueing a
   commit is one PState write of all its ops, which must stay small work for
   one microbatch. Writers split larger commits into several records."
  10000)

(def config-options
  "Indexer settings a [:config {option value}] record can change at runtime.
   :sync-token is not a setting: a writer stores a token of its choice and
   waits to read it back, which proves the indexer has read every record
   appended to the commit log before it (see rama-sail.bulk/await-applied!)."
  #{:commit-ops-per-microbatch :clear-quads-per-microbatch :sync-token})

(defn valid-config? [config]
  (and (map? config)
       (seq config)
       (every? (fn [[k v]]
                 (and (contains? config-options k)
                      (integer? v)
                      (if (= k :sync-token) (<= 0 v) (<= 1 v 10000000))))
               config)))

(defn valid-depot-record?
  "True for a record the indexer can apply: one quad operation (see
   valid-quad-op?), `[:commit [quad-op ...]]` holding 1 to max-commit-ops
   valid quad operations (one SAIL commit, queued and applied in order), or
   `[:config {option value}]` (see config-options).

   The depot accepts any object, and a record that throws in the topology
   fails its microbatch, which Rama retries from the start with the same data,
   forever. So the indexer checks every record with this and drops the rest.
   Direct depot writers can use it to check records before appending."
  [record]
  (or (valid-quad-op? record)
      (and (sequential? record)
           (= 2 (count record))
           (= :config (first record))
           (valid-config? (second record)))
      (and (sequential? record)
           (= 2 (count record))
           (= :commit (first record))
           (let [ops (second record)]
             (and (sequential? ops)
                  (<= 1 (count ops) max-commit-ops)
                  (every? valid-quad-op? ops))))))

(defn indexable-record?
  "valid-depot-record?, logging what is dropped. A [:clear-continue ...]
   or [:commit-continue ...] record is the indexer's own wake-up for pending
   work and is skipped silently.

   A dropped record is lost data, so it is logged as an error: Rama's
   log4j2.properties shows only errors from loggers outside Rama's own
   (rootLogger.level=error), so a warning never reaches a worker's log."
  [record]
  (cond
    (valid-depot-record? record) true
    (and (sequential? record) (#{:clear-continue :commit-continue} (first record))) false
    :else (do (log/error "Indexer dropped a malformed *triple-depot record:" (pr-str record))
              false)))

;; --- Commit queue ---
;; A :commit record carries a whole SAIL commit. Applying it inline would be
;; unbounded work for one microbatch (see graph clears below), so it is queued
;; in $$commit-queue and applied a bounded number of ops per microbatch. All
;; :commit records go to one depot partition (core/depot-partition-key), so
;; the queue is the arrival order of commits and they are applied in it.

(def commit-ops-per-microbatch
  "Default for the most queued commit ops applied in one microbatch. Commits
   are applied from one task, so this is the whole cluster's share. A
   microbatch must finish well inside Rama's phase timeout: 10,000 ops take
   about 2 s with the module's launch options and about 10 s on a module still
   running Rama's default flush settings, both measured on a laptop. Change it
   at runtime with a [:config {:commit-ops-per-microbatch n}] record
   (core/set-indexer-option!); a bulk load applies about 2.5x faster at 60,000."
  10000)

(defn commit-ops-budget [] commit-ops-per-microbatch)

(defn next-commit-seq
  "Queue key for a new commit, after `last-keys` (the last key, if any)."
  [last-keys]
  (if-let [k (first last-keys)] (inc k) 0))

(defn commit-slice
  "Next ops of a queued commit from position `pos`, at most `budget`."
  [ops pos budget]
  (let [end (min (count ops) (+ pos (max budget 0)))]
    {:part (subvec (vec ops) pos end)
     :next-pos end
     :done? (= end (count ops))}))

(defn quad-op-parts
  "[s p o c tx-time] of a quad op; an op without a tx-time gets the current time."
  [[_op [s p o c] tx-time]]
  [s p o c (or tx-time (System/currentTimeMillis))])

;; --- Commit clock ---
;; A graph clear deletes the quads stamped at or before it (delete-quad), so
;; the stamps decide whether a clear and an add of different commits take
;; effect in commit order. The queue knows that order; the writers' clocks do
;; not: with their tx-times as stamps, a quad added by a writer whose clock
;; ran ahead survived a clear committed after it, and a quad added by a writer
;; whose clock ran behind was removed by a clear committed before it. So a
;; commit's ops are stamped here, when the commit is queued.

(defn wall-clock-ms [] (System/currentTimeMillis))

(defn stamp-commit-ops
  "Stamps the ops of one :commit record from the commit clock, replacing the
   tx-times its writer gave them. `clock` is the last stamp given out and `now`
   the indexer's wall clock in milliseconds. Returns {:ops stamped ops, :clock
   last stamp used}.

   The first stamp is max(clock + 1, now): later than every stamp of every
   commit queued before, also when the wall clock stands still or steps back,
   and in milliseconds like the stamps of quads written before commits were
   stamped here and of single-op records. Within the commit the stamp
   advances at each step from a clear to a quad op, so an op after a clear is
   stamped later than the clear and survives it, and an add before a clear is
   removed by it: ops take effect in the order they are listed."
  [ops clock now]
  (let [base (max (inc clock) now)
        [stamped epoch] (reduce (fn [[out epoch prev-clear?] [op quad]]
                                  (let [clear? (= op :clear-context)
                                        epoch (if (and prev-clear? (not clear?)) (inc epoch) epoch)]
                                    [(conj! out [op quad (+ base epoch)]) epoch clear?]))
                                [(transient []) 0 false]
                                ops)]
    {:ops (persistent! stamped) :clock (+ base epoch)}))

(defn stamp-commit
  "stamp-commit-ops at the indexer's current time; `clock` is nil on a
   partition that has not stamped a commit yet."
  [ops clock]
  (stamp-commit-ops ops (or clock 0) (wall-clock-ms)))

;; --- Bounded graph clears ---

(def clear-quads-per-microbatch
  "Default (change at runtime with a [:config {:clear-quads-per-microbatch n}]
   record) for the most quads one task deletes for pending graph clears in one microbatch. A
   microbatch reads at most depot.microbatch.max.records (default 1000) records
   per partition, so this keeps clear work in the same range as ordinary load."
  1000)

(def clear-subjects-per-page
  "Subjects of a graph read per $$cspo page while clearing."
  200)

(defn clear-quads-budget [] clear-quads-per-microbatch)
(defn clear-page-subjects [] clear-subjects-per-page)

(defn merge-pending-clear
  "Pending-clear entry for a graph after a clear at `tx`. A later clear restarts
   the scan, since quads created between the two stamps may lie behind the
   cursor; an older or equal one changes nothing."
  [pending tx]
  (if (and pending (>= (:tx pending) tx))
    pending
    {:tx tx :cursor ""}))

(defn clear-slice
  "Next slice of a graph clear. `page` holds the [s p o] triples of up to
   `page-subjects` subjects in subject order. Takes whole subjects while they
   fit in `budget` quads (always at least one, so a subject larger than the
   budget still makes progress). Returns the quads to delete, the cursor (last
   subject taken) and whether the graph has been scanned to its end."
  [page page-subjects budget]
  (let [by-subject (partition-by first page)
        taken (loop [taken [] n 0 groups by-subject]
                (if-let [g (first groups)]
                  (if (or (empty? taken) (<= (+ n (count g)) budget))
                    (recur (conj taken g) (+ n (count g)) (rest groups))
                    taken)
                  taken))]
    {:quads (into [] cat taken)
     :next-cursor (or (some-> (last taken) first first) "")
     :exhausted? (and (< (count by-subject) page-subjects)
                      (= (count taken) (count by-subject)))}))

(deframaop delete-quad
  "Physically removes quad [s p o c] from every index, statistic and type view,
   if it exists and was created at or before `*max-tx`. Emits nothing.
   Shared by :del (max-tx = Long/MAX_VALUE) and graph clears (max-tx = the
   clear's tx-time: last-write-wins against later adds)."
  [*s *p *o *c *max-tx]
  ;; Module PStates are not in scope in a deframaop: resolve them by name on
  ;; whichever task the code is running on.
  (<<with-substitutions
   [$$cspo (this-module-pobject-task-global "$$cspo")
    $$global-stats (this-module-pobject-task-global "$$global-stats")
    $$ospc (this-module-pobject-task-global "$$ospc")
    $$posc (this-module-pobject-task-global "$$posc")
    $$pred-obj-count (this-module-pobject-task-global "$$pred-obj-count")
    $$pred-subj-count (this-module-pobject-task-global "$$pred-subj-count")
    $$predicate-stats (this-module-pobject-task-global "$$predicate-stats")
    $$quad-tx-time (this-module-pobject-task-global "$$quad-tx-time")
    $$spoc (this-module-pobject-task-global "$$spoc")
    $$subject-type-count (this-module-pobject-task-global "$$subject-type-count")
    $$subject-types (this-module-pobject-task-global "$$subject-types")
    $$type-subject-count (this-module-pobject-task-global "$$type-subject-count")
    $$type-subjects (this-module-pobject-task-global "$$type-subjects")]
    (|hash *s)
    (local-select> [(keypath *s *p *o *c)] $$quad-tx-time :> *quad-creation-time)
    ;; Delete only a quad that exists and was created at or before *max-tx
    (<<if (and> (some? *quad-creation-time)
                (>= *max-tx *quad-creation-time))
          ;; Claim the delete atomically with the check (same task, no
          ;; partitioner in between): a duplicate delete of this quad later in
          ;; the microbatch sees the entry gone and does not double-decrement
          ;; statistics.
          (local-transform> [(keypath *s *p *o *c) NONE>] $$quad-tx-time)
          (local-transform> [(keypath *s *p *o) (if-path (pred empty?) NONE>)] $$quad-tx-time)
          (local-transform> [(keypath *s *p) (if-path (pred empty?) NONE>)] $$quad-tx-time)
          (local-transform> [(keypath *s) (if-path (pred empty?) NONE>)] $$quad-tx-time)

          ;; Remove from all indices, pruning newly-empty containers
          (local-transform> [(keypath *s *p *o) (set-elem *c) NONE>] $$spoc)
          (local-transform> [(keypath *s *p *o) (if-path (pred empty?) NONE>)] $$spoc)
          (local-transform> [(keypath *s *p) (if-path (pred empty?) NONE>)] $$spoc)
          (local-transform> [(keypath *s) (if-path (pred empty?) NONE>)] $$spoc)
          (local-select> [(keypath *s) (view some?)] $$spoc :> *subj-still-exists)

          (|hash *p)
          (local-transform> [(keypath *p *o *s) (set-elem *c) NONE>] $$posc)
          (local-transform> [(keypath *p *o *s) (if-path (pred empty?) NONE>)] $$posc)
          (local-transform> [(keypath *p *o) (if-path (pred empty?) NONE>)] $$posc)
          (local-transform> [(keypath *p) (if-path (pred empty?) NONE>)] $$posc)

          (|hash *o)
          (local-transform> [(keypath *o *s *p) (set-elem *c) NONE>] $$ospc)
          (local-transform> [(keypath *o *s *p) (if-path (pred empty?) NONE>)] $$ospc)
          (local-transform> [(keypath *o *s) (if-path (pred empty?) NONE>)] $$ospc)
          (local-transform> [(keypath *o) (if-path (pred empty?) NONE>)] $$ospc)

          (|hash *c)
          (local-transform> [(keypath *c *s *p) (set-elem *o) NONE>] $$cspo)
          (local-transform> [(keypath *c *s *p) (if-path (pred empty?) NONE>)] $$cspo)
          (local-transform> [(keypath *c *s) (if-path (pred empty?) NONE>)] $$cspo)
          (local-transform> [(keypath *c) (if-path (pred empty?) NONE>)] $$cspo)

          (|hash *p)
          (local-select> [(keypath *p :count)] $$predicate-stats :> *cur-pred-count)
          (identity (= *cur-pred-count 1) :> *pred-vanished)
          ;; termval: value already read above — (term ...) would re-read
          (dec-floor-zero *cur-pred-count :> *next-pred-count)
          (local-transform> [(keypath *p :count) (termval *next-pred-count)] $$predicate-stats)

          ;; Occurrence counters never store 0: a counter that reaches 0 is
          ;; removed (with its emptied parent map), so "absent" is the only
          ;; zero state and the add path's first-occurrence check sees it.
          ;; Decrement distinct subjects only when last triple for (pred, subject) removed
          (local-select> [(keypath *p *s)] $$pred-subj-count :> *cur-subj-count)
          (dec-floor-zero *cur-subj-count :> *next-subj-count)
          (<<if (= *cur-subj-count 1)
                (local-transform> [(keypath *p :distinct-subjects) (nil->val 0) (term dec-floor-zero)] $$predicate-stats)
                (else>))
          (<<if (zero? *next-subj-count)
                (local-transform> [(keypath *p *s) NONE>] $$pred-subj-count)
                (local-transform> [(keypath *p) (if-path (pred empty?) NONE>)] $$pred-subj-count)
                (else>)
                (local-transform> [(keypath *p *s) (termval *next-subj-count)] $$pred-subj-count))

          ;; Decrement distinct objects only when last triple for (pred, object) removed
          (local-select> [(keypath *p *o)] $$pred-obj-count :> *cur-obj-count)
          (dec-floor-zero *cur-obj-count :> *next-obj-count)
          (<<if (= *cur-obj-count 1)
                (local-transform> [(keypath *p :distinct-objects) (nil->val 0) (term dec-floor-zero)] $$predicate-stats)
                (else>))
          (<<if (zero? *next-obj-count)
                (local-transform> [(keypath *p *o) NONE>] $$pred-obj-count)
                (local-transform> [(keypath *p) (if-path (pred empty?) NONE>)] $$pred-obj-count)
                (else>)
                (local-transform> [(keypath *p *o) (termval *next-obj-count)] $$pred-obj-count))

          (|global)
          (local-transform> [(keypath :total-triples) (nil->val 0) (term dec-floor-zero)] $$global-stats)
          (<<if (not *subj-still-exists)
                (local-transform> [(keypath :total-subjects) (nil->val 0) (term dec-floor-zero)] $$global-stats))
          (<<if *pred-vanished
                (local-transform> [(keypath :total-predicates) (nil->val 0) (term dec-floor-zero)] $$global-stats))
          ;; Update type views if this is an rdf:type triple (context-aware cardinality)
          (<<if (= *p RDF-TYPE-PREDICATE)
                ;; Decrement type->subject occurrence count
                (|hash *o)
                (local-select> [(keypath *o *s)] $$type-subject-count :> *cur-ts-count)
                (dec-floor-zero *cur-ts-count :> *next-ts-count)
                ;; Only remove from type view if this was the LAST occurrence
                (<<if (= *cur-ts-count 1)
                      (local-transform> [(keypath *o) (set-elem *s) NONE>] $$type-subjects)
                      (local-transform> [(keypath *o) (if-path (pred empty?) NONE>)] $$type-subjects)
                      (else>))
                (<<if (zero? *next-ts-count)
                      (local-transform> [(keypath *o *s) NONE>] $$type-subject-count)
                      (local-transform> [(keypath *o) (if-path (pred empty?) NONE>)] $$type-subject-count)
                      (else>)
                      (local-transform> [(keypath *o *s) (termval *next-ts-count)] $$type-subject-count))
                ;; Decrement subject->type occurrence count (symmetric)
                (|hash *s)
                (local-select> [(keypath *s *o)] $$subject-type-count :> *cur-st-count)
                (dec-floor-zero *cur-st-count :> *next-st-count)
                ;; Only remove from subject-types view if this was the LAST occurrence
                (<<if (= *cur-st-count 1)
                      (local-transform> [(keypath *s) (set-elem *o) NONE>] $$subject-types)
                      (local-transform> [(keypath *s) (if-path (pred empty?) NONE>)] $$subject-types)
                      (else>))
                (<<if (zero? *next-st-count)
                      (local-transform> [(keypath *s *o) NONE>] $$subject-type-count)
                      (local-transform> [(keypath *s) (if-path (pred empty?) NONE>)] $$subject-type-count)
                      (else>)
                      (local-transform> [(keypath *s *o) (termval *next-st-count)] $$subject-type-count))))))

(deframaop apply-quad-op
  "Applies one quad operation (:add, :del or :clear-context), whether it came
   as its own depot record or from a queued commit. Emits nothing."
  [*op *s *p *o *c *tx-time]
  ;; Module PStates are not in scope in a deframaop: resolve them by name on
  ;; whichever task the code is running on.
  (<<with-substitutions
   [$$cspo (this-module-pobject-task-global "$$cspo")
    $$global-stats (this-module-pobject-task-global "$$global-stats")
    $$ospc (this-module-pobject-task-global "$$ospc")
    $$pending-clears (this-module-pobject-task-global "$$pending-clears")
    $$posc (this-module-pobject-task-global "$$posc")
    $$pred-obj-count (this-module-pobject-task-global "$$pred-obj-count")
    $$pred-subj-count (this-module-pobject-task-global "$$pred-subj-count")
    $$predicate-stats (this-module-pobject-task-global "$$predicate-stats")
    $$quad-tx-time (this-module-pobject-task-global "$$quad-tx-time")
    $$spoc (this-module-pobject-task-global "$$spoc")
    $$subject-type-count (this-module-pobject-task-global "$$subject-type-count")
    $$subject-types (this-module-pobject-task-global "$$subject-types")
    $$type-subject-count (this-module-pobject-task-global "$$type-subject-count")
    $$type-subjects (this-module-pobject-task-global "$$type-subjects")]
    (<<cond
     (case> (= *op :add))
     ;; Check if this quad already exists (for idempotent stats tracking)
     (|hash *s)
     (local-select> [(keypath *s *p *o *c)] $$quad-tx-time :> *existing-tx-time)
     ;; Quad is becoming visible iff it doesn't already exist
     (identity (nil? *existing-tx-time) :> *becoming-visible)

     ;; Claim visibility IMMEDIATELY, on the same task as the check with
     ;; no partitioner in between: ops between partitioners run atomically
     ;; per event, so a duplicate :add of the same quad later in this
     ;; microbatch observes the entry and is NOT "becoming visible".
     ;; (Previously the write happened 4 hops later, so concurrent
     ;; duplicates each saw nil and permanently double-counted stats.)
     ;;
     ;; A re-add of an already-visible quad must still advance its
     ;; creation stamp to max(existing, tx): a :clear-context of the same
     ;; context (different partition, so unordered relative to this add
     ;; within a microbatch) deletes iff clear-tx >= creation-tx. Without
     ;; the refresh, "CLEAR GRAPH g; re-INSERT unchanged quads into g"
     ;; deleted those quads whenever the add happened to run first.
     ;; Existing stamp already read above -> termval is a pure write.
     (<<if (or> *becoming-visible (> *tx-time *existing-tx-time))
           (local-transform> [(keypath *s *p *o *c) (termval *tx-time)] $$quad-tx-time)
           (else>))

     ;; Subject visibility must be sampled BEFORE the $$spoc insert on
     ;; this same task: a brand-new subject means :total-subjects grows.
     (local-select> [(keypath *s) (view some?)] $$spoc :> *subj-existed)
     (new-subject? *becoming-visible *subj-existed :> *new-subject)

     ;; Update indices (idempotent - set semantics)
     (local-transform> [(keypath *s *p *o) NIL->SET NONE-ELEM (termval *c)] $$spoc)
     (|hash *p) (local-transform> [(keypath *p *o *s) NIL->SET NONE-ELEM (termval *c)] $$posc)
     (|hash *o) (local-transform> [(keypath *o *s *p) NIL->SET NONE-ELEM (termval *c)] $$ospc)
     (|hash *c) (local-transform> [(keypath *c *s *p) NIL->SET NONE-ELEM (termval *o)] $$cspo)

     ;; Only update statistics if quad is BECOMING VISIBLE (not already visible)
     ;; This ensures idempotent adds don't inflate counts
     (<<if *becoming-visible
           ;; Update statistics with accurate distinct tracking.
           ;; The :count read and increment are adjacent on the predicate
           ;; task, so the 0->1 transition (new predicate) is race-free.
           (|hash *p)
           (local-select> [(keypath *p :count)] $$predicate-stats :> *prev-pred-count)
           (nil-or-zero? *prev-pred-count :> *new-predicate)
           ;; termval: value already read above — (term inc) would re-read
           (inc-or-init *prev-pred-count :> *next-pred-count)
           (local-transform> [(keypath *p :count) (termval *next-pred-count)] $$predicate-stats)

           ;; Track distinct subjects: increment only when first triple for (pred, subject)
           (local-select> [(keypath *p *s)] $$pred-subj-count :> *prev-subj-count)
           (inc-or-init *prev-subj-count :> *next-subj-count)
           (local-transform> [(keypath *p *s) (termval *next-subj-count)] $$pred-subj-count)
           (<<if (nil-or-zero? *prev-subj-count)
                 (local-transform> [(keypath *p :distinct-subjects) (nil->val 0) (term inc)] $$predicate-stats))

           ;; Track distinct objects: increment only when first triple for (pred, object)
           (local-select> [(keypath *p *o)] $$pred-obj-count :> *prev-obj-count)
           (inc-or-init *prev-obj-count :> *next-obj-count)
           (local-transform> [(keypath *p *o) (termval *next-obj-count)] $$pred-obj-count)
           (<<if (nil-or-zero? *prev-obj-count)
                 (local-transform> [(keypath *p :distinct-objects) (nil->val 0) (term inc)] $$predicate-stats))

           ;; Update global statistics (single global partition)
           (|global)
           (local-transform> [(keypath :total-triples) (nil->val 0) (term inc)] $$global-stats)
           (<<if *new-subject
                 (local-transform> [(keypath :total-subjects) (nil->val 0) (term inc)] $$global-stats))
           (<<if *new-predicate
                 (local-transform> [(keypath :total-predicates) (nil->val 0) (term inc)] $$global-stats))

           ;; --- Materialized View Maintenance (add) ---
           ;; If this is an rdf:type triple, update type views with context-aware cardinality.
           (<<if (= *p RDF-TYPE-PREDICATE)
                 ;; *o is the type, *s is the subject
                 ;; Track type->subject occurrence count
                 (|hash *o)
                 (local-select> [(keypath *o *s)] $$type-subject-count :> *prev-ts-count)
                 (inc-or-init *prev-ts-count :> *next-ts-count)
                 (local-transform> [(keypath *o *s) (termval *next-ts-count)] $$type-subject-count)
                 ;; Only add to type view if this is the FIRST occurrence
                 (<<if (nil-or-zero? *prev-ts-count)
                       (local-transform> [(keypath *o) NIL->SET NONE-ELEM (termval *s)] $$type-subjects))
                 ;; Track subject->type occurrence count (symmetric)
                 (|hash *s)
                 (local-select> [(keypath *s *o)] $$subject-type-count :> *prev-st-count)
                 (inc-or-init *prev-st-count :> *next-st-count)
                 (local-transform> [(keypath *s *o) (termval *next-st-count)] $$subject-type-count)
                 ;; Only add to subject-types view if this is the FIRST occurrence
                 (<<if (nil-or-zero? *prev-st-count)
                       (local-transform> [(keypath *s) NIL->SET NONE-ELEM (termval *o)] $$subject-types))))

     (case> (= *op :del))
     (delete-quad *s *p *o *c Long/MAX_VALUE)

     (case> (= *op :clear-context))
     ;; Only REGISTER the clear here. Deleting every quad of the graph
     ;; in this microbatch is unbounded work: past the phase timeout
     ;; the microbatch fails and retries from the start with the same
     ;; data, forever, blocking the indexer. The batch block below
     ;; deletes a bounded slice per microbatch instead.
     ;; A single :clear-context record is already on c's partition
     ;; (depot-partition-key); the hop makes that explicit.
     (|hash *c)
     (local-select> [(keypath *c)] $$pending-clears :> *pending)
     (merge-pending-clear *pending *tx-time :> *merged)
     (local-transform> [(keypath *c) (termval *merged)] $$pending-clears))))

(defn rdf-indexer-sources
  "Wires up the core RDF indexer ETL on microbatch topology `mb`.
   Handles :add, :del, and :clear-context operations from *triple-depot, sent
   one per record or as a :commit record. Commits ($$commit-queue) and graph
   clears ($$pending-clears) are applied in bounded slices, one per microbatch.
   Requires all PStates from declare-rdf-index-pstates to be declared on `mb`."
  [mb]
  (<<sources mb
             (source> *triple-depot :> %microbatch)
             ;; --- Depot records ---
             ;; [op [s p o c] tx-time] is applied here; [:commit [quad-op ...]] is
             ;; queued. A batch block so that the batches below run after every
             ;; record of this microbatch.
             (<<batch
              (%microbatch :> *msg)
              ;; Drops malformed records (they would throw and block the indexer
              ;; forever) and the wake-up records appended below.
              (filter> (indexable-record? *msg))
              (first *msg :> *op)
              (<<cond
               (case> (= *op :config))
               ;; Runtime settings, written to every task (read by the batches below)
               (ops/explode (seq (second *msg)) :> [*option *value])
               (|all)
               (local-transform> [(keypath *option) (termval *value)] $$indexer-config)

               (case> (= *op :commit))
                    ;; Queue the commit behind those already waiting. Reads see
                    ;; this microbatch's earlier writes, so two commits in one
                    ;; microbatch get consecutive keys.
                    (local-select> [(sorted-map-range-to-end 1) (subselect MAP-KEYS)]
                                   $$commit-queue :> *last-keys)
                    (next-commit-seq *last-keys :> *seq)
                    ;; Stamp the ops in queue order (see stamp-commit-ops). The
                    ;; clock is read and written on this task with no partitioner
                    ;; in between, so two commits in one microbatch get
                    ;; increasing stamps.
                    (local-select> STAY $$commit-clock :> *clock)
                    (stamp-commit (second *msg) *clock :> {*commit-ops :ops *next-clock :clock})
                    (local-transform> (termval *next-clock) $$commit-clock)
                    (local-transform> [(keypath *seq) (termval {:ops *commit-ops :pos 0})] $$commit-queue)

               (default>)
               (quad-op-parts *msg :> [*s *p *o *c *tx-time])
               (apply-quad-op *op *s *p *o *c *tx-time)))

             ;; --- Queued commits ---
             ;; After the record batch, so a commit queued in this microbatch
             ;; starts here: one within the budget is fully applied by the time
             ;; the microbatch that carried it commits. Oldest commit first.
             (<<batch
              (|all)
              (local-select> [(keypath :commit-ops-per-microbatch)] $$indexer-config :> *configured)
              (or> *configured (commit-ops-budget) :> *task-budget)
              (loop<- [*budget *task-budget :> *slice]
                      (local-select> [(sorted-map-range-from-start 1) (subselect ALL)]
                                     $$commit-queue :> *entries)
                      (<<if (seq *entries)
                            (identity (first *entries) :> [*seq {:keys [*ops *pos]}])
                            (commit-slice *ops *pos *budget :> {:keys [*part *next-pos *done?]})
                            (<<if *done?
                                  (local-transform> [(keypath *seq) NONE>] $$commit-queue)
                                  (else>)
                                  (local-transform> [(keypath *seq :pos) (termval *next-pos)] $$commit-queue))
                            (:> *part)
                            (- *budget (count *part) :> *left)
                            (<<if (> *left 0)
                                  (continue> *left)
                                  (else>)
                                  ;; Budget spent with commits possibly left: wake the
                                  ;; indexer (see the clear batch below).
                                  (depot-partition-append! *triple-depot [:commit-continue [nil]] :append-ack))
                            (else>)))
              (ops/explode *slice :> *queued-op)
              (first *queued-op :> *op)
              (quad-op-parts *queued-op :> [*s *p *o *c *tx-time])
              (apply-quad-op *op *s *p *o *c *tx-time))

             ;; --- Bounded graph clears ---
             ;; Runs once per microbatch on every task, AFTER the batch blocks
             ;; above completed on all tasks, so a clear registered in this
             ;; microbatch (by a record or a queued commit) starts here: a graph smaller than the budget is gone
             ;; by the time the microbatch that carried its clear commits.
             (<<batch
              (|all)
              ;; bound first: a call inside a path's options map is not evaluated
              (clear-page-subjects :> *page-size)
              (local-select> [(keypath :clear-quads-per-microbatch)] $$indexer-config :> *configured)
              (or> *configured (clear-quads-budget) :> *task-budget)
              (loop<- [*budget *task-budget *after "" :> *gc *clear-tx *slice]
                      (local-select> [(sorted-map-range-from *after {:max-amt 1 :inclusive? false})
                                      (subselect ALL)]
                                     $$pending-clears :> *entries)
                      (<<if (seq *entries)
                            (identity (first *entries) :> [*pc {:keys [*tx *cursor]}])
                            (local-select> [(keypath *pc)
                                            (sorted-map-range-from *cursor {:max-amt *page-size
                                                                            :inclusive? false})
                                            (subselect ALL (collect-one FIRST)
                                                       LAST ALL (collect-one FIRST)
                                                       LAST ALL)]
                                           $$cspo :> *page)
                            (clear-slice *page *page-size *budget
                                         :> {:keys [*quads *next-cursor *exhausted?]})
                            (<<if *exhausted?
                                  (local-transform> [(keypath *pc) NONE>] $$pending-clears)
                                  (else>)
                                  (local-transform> [(keypath *pc :cursor) (termval *next-cursor)] $$pending-clears))
                            (:> *pc *tx *quads)
                            (- *budget (count *quads) :> *left)
                            (<<if (> *left 0)
                                  (continue> *left (ifexpr *exhausted? *pc *after))
                                  (else>)
                                  ;; Budget spent with clears possibly left: wake the
                                  ;; indexer for the next slice. With no new depot data
                                  ;; the next microbatch could be up to a minute away.
                                  ;; The record carries no work, so a duplicate from a
                                  ;; retried microbatch is harmless.
                                  (depot-partition-append! *triple-depot [:clear-continue [*pc]] :append-ack))
                            (else>)))
              (ops/explode *slice :> [*s *p *o])
              (delete-quad *s *p *o *gc *clear-tx))))

(ns rama-sail.bulk
  "Bulk loading: streams quads to the module as :commit depot records.

   A SAIL transaction keeps every statement in client memory until commit and
   nets its operations against each other. For loading a large file that is
   wasted work. This namespace appends quads in chunks, one `[:commit ...]`
   record per chunk (one round trip per 5,000 quads instead of one per quad),
   and keeps the indexer's commit queue short so memory stays bounded on both
   sides. The indexer applies the records in order, a bounded number of quads
   per microbatch (see rama-sail.module.indexer).

   Requires a module with :commit record support (the \"pending-commit-count\"
   query topology)."
  (:require [clojure.java.io :as io]
            [clojure.tools.logging :as log]
            [com.rpl.rama :as rama]
            [com.rpl.rama.path :refer [keypath]]
            [rama-sail.core :as core]
            [rama-sail.module.indexer :as idx]
            [rama-sail.sail.serialization :as ser])
  (:import (java.util Collections WeakHashMap)
           (org.eclipse.rdf4j.model Statement)
           (org.eclipse.rdf4j.rio RDFFormat RDFParser Rio)
           (org.eclipse.rdf4j.rio.helpers AbstractRDFHandler BasicParserSettings)))

(def default-chunk-size
  "Quads per :commit record."
  5000)

(def default-max-queued
  "Commit records allowed to wait in the indexer's queue before the loader
   pauses. Bounds the queue (it lives on one task) to about this many chunks,
   while leaving the indexer more than one microbatch of work."
  16)

(defn- pending-commits [pending-qt] (rama/foreign-invoke-query pending-qt))

(def ^:private foreign-token-patience-ms
  "How long a sync round keeps waiting for its token once another writer's
   token has replaced it (only writers in other processes do that: in one
   process the rounds are shared, see await-applied!)."
  5000)

(def ^:private round-limit-ms
  "How long a sync round waits for its token while nobody else has written
   one. Longer than any healthy microbatch, so a slow microbatch is waited
   for instead of being taken for a lost token."
  60000)

(defn- sync-round!
  "Appends a marker to the commit log and waits until the indexer has
   processed it. Every :commit record appended before the marker has then been
   read (the commit log is one depot partition, read in order), and every
   microbatch before the one that read the marker has committed on all tasks.
   Returns false if the marker was not seen: a writer in another process
   replaced it (after foreign-token-patience-ms), or the indexer is far behind
   (after round-limit-ms). The caller tries again."
  [depot config-pstate]
  (let [read-token #(rama/foreign-select-one (keypath :sync-token) config-pstate {:pkey 0})
        before (read-token)
        token (inc (long (rand-int Integer/MAX_VALUE)))
        appended (System/currentTimeMillis)]
    (rama/foreign-append! depot [:config {:sync-token token}] :append-ack)
    (loop []
      (let [seen (read-token)
            waited (- (System/currentTimeMillis) appended)]
        (cond
          (= token seen) true
          (and (not= before seen) (> waited foreign-token-patience-ms)) false
          (> waited round-limit-ms) false
          :else (do (Thread/sleep 25) (recur)))))))

;; Waiters on one module share sync rounds. Each round appends one token, so
;; concurrent waiters in this process never replace each other's token, and N
;; waiters need about two rounds in total instead of two each.
;; cluster -> {module-name barrier}; weak keys, so a closed cluster is dropped.
(def ^:private barriers (Collections/synchronizedMap (WeakHashMap.)))

(defn- barrier [cluster module-name]
  (locking barriers
    (let [per-module (or (.get ^java.util.Map barriers cluster)
                         (let [m (atom {})] (.put ^java.util.Map barriers cluster m) m))]
      (or (get @per-module module-name)
          (let [b {:lock (Object.)
                   ;; :started  rounds started so far (a round's number is its position)
                   ;; :running? a round is in progress
                   ;; :streak   idle rounds in a row, ending with the last finished one
                   ;; :last-good the last round that ended a streak of two or more
                   :state (atom {:started 0 :running? false :streak 0 :last-good 0})
                   :depot (rama/foreign-depot cluster module-name "*triple-depot")
                   :config (rama/foreign-pstate cluster module-name "$$indexer-config")
                   :commits (rama/foreign-query cluster module-name "pending-commit-count")
                   :clears (rama/foreign-query cluster module-name "pending-clear-count")}]
            (swap! per-module assoc module-name b)
            b)))))

(defn- run-round!
  "One sync round, then the idle check. Returns :idle, :busy or :unseen."
  [{:keys [depot config commits clears]}]
  (cond
    (not (sync-round! depot config)) :unseen
    (and (zero? (rama/foreign-invoke-query commits))
         (zero? (rama/foreign-invoke-query clears))) :idle
    :else :busy))

(defn- finish-round! [{:keys [lock state]} round outcome]
  (locking lock
    (swap! state (fn [{:keys [streak] :as s}]
                   (let [streak (if (= :idle outcome) (inc streak) 0)]
                     (cond-> (assoc s :running? false :streak streak)
                       (>= streak 2) (assoc :last-good round)))))
    (.notifyAll ^Object lock)))

(defn await-applied!
  "Block until the indexer has applied every :commit record appended so far,
   and every graph clear. Unlike the pending-commit-count query alone, this
   also covers a record that was appended but that the indexer has not read
   yet. On a store with other writers it waits for their commits too. Throws
   after `timeout-ms` (default 1 hour), an ex-info whose data has
   `:rama-sail.bulk/timeout true`; what was appended is durable and will apply.

   Done after two idle sync rounds in a row that both started after the call:
   the first says the last slice was handed out, the second that the
   microbatch which applied it has committed on every task. Concurrent callers
   in this process share the rounds (one runs at a time, run by one of the
   callers), so they cost about as much as one caller."
  ([cluster module-name] (await-applied! cluster module-name 3600000))
  ([cluster module-name timeout-ms]
   (let [{:keys [lock state] :as b} (barrier cluster module-name)
         deadline (+ (System/currentTimeMillis) timeout-ms)
         ;; a round already running started before this call: it does not count
         after-round (locking lock (:started @state))]
     (loop []
       (let [step (locking lock
                    (let [{:keys [last-good running? started]} @state
                          left (- deadline (System/currentTimeMillis))]
                      (cond
                        (>= last-good (+ after-round 2)) :done
                        (neg? left) :timeout
                        running? (do (.wait ^Object lock (min left 1000)) :again)
                        :else (let [round (inc started)]
                                (swap! state assoc :started round :running? true)
                                round))))]
         (case step
           :done nil
           :timeout (throw (ex-info "Timed out waiting for the indexer to apply queued commits"
                                    {::timeout true :timeout-ms timeout-ms}))
           :again (recur)
           (let [outcome (try (run-round! b)
                              (catch Throwable t
                                (finish-round! b step :failed)
                                (throw t)))]
             (finish-round! b step outcome)
             (when (= :unseen outcome) (Thread/sleep 100))
             (recur))))))))

(defn loader
  "A bulk loader for `module-name` on `cluster` (a cluster manager or an
   in-process cluster). Returns a map for add-quad! and finish!.

   Options:
     :chunk-size - quads per :commit record (default 5000, at most the
                   indexer's max-commit-ops)
     :max-queued - commit records allowed to wait in the indexer's queue
                   before appending pauses (default 16)
     :tx-time    - no longer has an effect: the indexer stamps the quads
                   of a commit record itself, in commit order (see
                   rama-sail.module.indexer/stamp-commit-ops), so a later
                   CLEAR of a graph removes every quad loaded before it."
  [cluster module-name & {:keys [chunk-size max-queued tx-time]
                          :or {chunk-size default-chunk-size
                               max-queued default-max-queued}}]
  {:pre [(pos-int? chunk-size) (<= chunk-size idx/max-commit-ops) (pos-int? max-queued)]}
  {:depot (rama/foreign-depot cluster module-name "*triple-depot")
   :pending-qt (try (rama/foreign-query cluster module-name "pending-commit-count")
                    (catch Exception e
                      (throw (ex-info (str "Module " module-name " does not accept :commit records "
                                           "(no pending-commit-count query topology); update the module")
                                      {:module-name module-name} e))))
   :chunk-size chunk-size
   :max-queued max-queued
   :tx-time (or tx-time (System/currentTimeMillis))
   :buffer (volatile! (transient []))
   :count (volatile! 0)
   :started (System/nanoTime)})

(defn- flush-chunk! [{:keys [depot pending-qt max-queued buffer count]}]
  (let [ops (persistent! @buffer)]
    (vreset! buffer (transient []))
    (when (seq ops)
      ;; Backpressure: the queue is durable, but there is no point in parking
      ;; the whole file in it faster than the indexer drains it.
      (loop []
        (when (>= (pending-commits pending-qt) max-queued)
          (Thread/sleep 50)
          (recur)))
      (rama/foreign-append! depot [:commit ops] :append-ack)
      (vswap! count + (clojure.core/count ops)))))

(defn add-quad!
  "Queue one quad `[s p o c]` of canonical term strings (see
   rama-sail.sail.serialization/val->str; the default graph is
   core/DEFAULT-CONTEXT-VAL). Appends a :commit record when the chunk is full.
   Not thread-safe: use one loader per thread."
  [{:keys [buffer chunk-size tx-time] :as ldr} quad]
  (vswap! buffer conj! [:add quad tx-time])
  (when (>= (clojure.core/count @buffer) chunk-size)
    (flush-chunk! ldr)))

(defn finish!
  "Append what is left. Returns {:count :time-ms :triples-per-sec}: quads
   appended, and the time since the loader was created. The quads are durable
   when this returns; they are queryable once the indexer has applied them
   (await-applied!)."
  [{:keys [count started] :as ldr}]
  (flush-chunk! ldr)
  (let [ms (/ (- (System/nanoTime) started) 1e6)]
    {:count @count :time-ms ms :triples-per-sec (if (pos? ms) (/ @count (/ ms 1000.0)) 0.0)}))

(defn- run-load!
  "Runs `feed!` (which calls add-quad! on the loader), then finishes and
   optionally waits. With :commit-ops-per-microbatch, raises the indexer's
   apply budget for the duration of the load and restores the default after
   (which requires waiting for the load to be applied)."
  [cluster module-name {:keys [wait? commit-ops-per-microbatch] :or {wait? true} :as opts} feed!]
  (let [ldr (apply loader cluster module-name
                   (mapcat identity (select-keys opts [:chunk-size :max-queued :tx-time])))
        depot (:depot ldr)]
    (when commit-ops-per-microbatch
      (core/set-indexer-option! depot :commit-ops-per-microbatch commit-ops-per-microbatch))
    (try
      (feed! ldr)
      (let [stats (finish! ldr)]
        (when (or wait? commit-ops-per-microbatch) (await-applied! cluster module-name))
        (assoc stats :total-time-ms (/ (- (System/nanoTime) (:started ldr)) 1e6)))
      (finally
        (when commit-ops-per-microbatch
          (core/set-indexer-option! depot :commit-ops-per-microbatch idx/commit-ops-per-microbatch))))))

(defn load-quads!
  "Bulk-load a sequence of `[s p o c]` quads. Options as for `loader`, plus:
     :wait? - block until the indexer has applied everything (default true)
     :commit-ops-per-microbatch - raise the indexer's apply budget for this
       load (see core/set-indexer-option! for the risk) and restore the
       default afterwards. The setting is store-wide while the load runs.
       A larger budget needs more worker heap (see
       rama-sail.module.indexer/commit-ops-per-microbatch): 30,000 fits
       Rama's default 4 GB worker heap with room to spare, 60,000 only just.
   Returns {:count :time-ms :triples-per-sec :total-time-ms}."
  [cluster module-name quads & {:as opts}]
  (run-load! cluster module-name opts (fn [ldr] (doseq [q quads] (add-quad! ldr q)))))

(defn- rdf-format ^RDFFormat [file format]
  (or format
      (.orElse (Rio/getParserFormatForFileName (str file)) nil)
      ;; N-Triples is a subset of Turtle; the Turtle parser is always on the classpath
      RDFFormat/TURTLE))

(defn create-parser
  "A Rio parser for `fmt` that keeps language tags as written. RDF4J 6
   lowercases them by default; RDF4J 5 kept them, as the SPARQL parser still
   does, so stored data, SPARQL constants and later loads agree."
  ^RDFParser [^RDFFormat fmt]
  (doto (Rio/createParser fmt)
    (-> .getParserConfig (.set BasicParserSettings/NORMALIZE_LANGUAGE_TAGS false))))

(defn load-file!
  "Bulk-load an RDF file (N-Triples, Turtle, TriG, N-Quads, RDF/XML, JSON-LD),
   streaming: the file is never held in memory, except JSON-LD, which the
   parser reads whole. A JSON-LD file's remote @context must be inline or on
   RDF4J's list of well-known contexts (JSONLDSettings/WHITELIST). Triples
   without a graph go to `:context` (default: the default graph). Options as
   for `load-quads!`, plus :format (an RDFFormat; default: from the file name)
   and :context (canonical graph string). Returns the load-quads! stats."
  [cluster module-name file & {:keys [format context] :or {context core/DEFAULT-CONTEXT-VAL} :as opts}]
  (let [fmt (rdf-format file format)
        parser (create-parser fmt)]
    (log/info "Bulk loading" (str file) "as" (.getName fmt))
    (run-load! cluster module-name opts
               (fn [ldr]
                 (.setRDFHandler parser
                                 (proxy [AbstractRDFHandler] []
                                   (handleStatement [^Statement st]
                                     (add-quad! ldr [(ser/val->str (.getSubject st))
                                                     (ser/val->str (.getPredicate st))
                                                     (ser/val->str (.getObject st))
                                                     (if-let [c (.getContext st)] (ser/val->str c) context)]))))
                 (with-open [in (io/input-stream file)]
                   (.parse parser in ""))))))

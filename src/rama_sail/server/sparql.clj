(ns rama-sail.server.sparql
  "W3C SPARQL Protocol HTTP endpoint for Rama Sail.

   Exposes a SPARQL query endpoint compatible with gdotv and other
   SPARQL clients connecting as 'Eclipse RDF4J' data sources.

   Usage:
     ;; IPC mode (dev/test)
     lein run -m rama-sail.server.sparql -- --port 7200 --mode ipc

     ;; Cluster mode (production)
     lein run -m rama-sail.server.sparql -- --port 7200 --mode cluster --host localhost --rama-port 1973"
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.tools.logging :as log]
            [rama-sail.bulk :as bulk]
            [rama-sail.metrics :as metrics]
            [rama-sail.sail.serialization :as ser]
            [rama-sail.server.connection :as conn]
            [ring.adapter.jetty :as jetty]
            [ring.middleware.params :refer [wrap-params]])
  (:import [java.io ByteArrayOutputStream File InputStream]
           [java.util.concurrent ConcurrentHashMap]
           [java.util.function Function]
           [org.eclipse.rdf4j.common.net ParsedIRI]
           [org.eclipse.rdf4j.model IRI Resource Statement Value]
           [org.eclipse.rdf4j.query QueryLanguage
            TupleQuery GraphQuery BooleanQuery Update]
           [org.eclipse.rdf4j.query.resultio QueryResultIO
            TupleQueryResultFormat BooleanQueryResultFormat]
           [org.eclipse.rdf4j.repository RepositoryConnection]
           [org.eclipse.rdf4j.rio RDFFormat RDFParseException Rio]
           [org.eclipse.rdf4j.rio.helpers AbstractRDFHandler]
           [org.eclipse.rdf4j.repository.sail SailRepository])
  (:gen-class))

;; ---------------------------------------------------------------------------
;; Content Negotiation
;; ---------------------------------------------------------------------------

(def ^:private tuple-formats
  "Supported formats for SELECT/ASK tuple results, ordered by preference."
  [{:media-type "application/sparql-results+json" :format TupleQueryResultFormat/JSON}
   {:media-type "application/sparql-results+xml"  :format TupleQueryResultFormat/SPARQL}
   {:media-type "text/csv"                        :format TupleQueryResultFormat/CSV}
   {:media-type "text/tab-separated-values"       :format TupleQueryResultFormat/TSV}])

(def ^:private boolean-formats
  "Supported formats for ASK boolean results."
  [{:media-type "application/sparql-results+json" :format BooleanQueryResultFormat/JSON}
   {:media-type "application/sparql-results+xml"  :format BooleanQueryResultFormat/SPARQL}])

(def ^:private rdf-formats
  "Supported formats for CONSTRUCT/DESCRIBE graph results."
  [{:media-type "text/turtle"         :format RDFFormat/TURTLE}
   {:media-type "application/rdf+xml"  :format RDFFormat/RDFXML}
   {:media-type "application/n-triples" :format RDFFormat/NTRIPLES}])

(defn- parse-accept
  "Parse Accept header into ordered list of media types, most preferred first.
   Stable sort: entries with equal q-values preserve their original order."
  [accept-header]
  (if (str/blank? accept-header)
    ["*/*"]
    (->> (str/split accept-header #",")
         (map str/trim)
         (map-indexed (fn [idx entry]
                        (let [[media-type & params] (str/split entry #";")
                              q (or (some->> params
                                             (some #(when (str/starts-with? (str/trim %) "q=")
                                                      (str/trim %)))
                                             (re-find #"q=([\d.]+)")
                                             second
                                             parse-double)
                                    1.0)]
                          {:media-type (str/trim media-type) :q q :idx idx})))
         ;; Stable sort: by q descending, then by original order ascending
         (sort-by (juxt (comp - :q) :idx))
         (map :media-type))))

(defn- media-range-matches?
  "Check if a media range matches a specific media type.
   Supports exact match, type/* ranges, and */* wildcard."
  [range-str media-type-str]
  (cond
    (= range-str "*/*") true
    (str/ends-with? range-str "/*")
    (let [range-type (subs range-str 0 (str/index-of range-str "/"))]
      (str/starts-with? media-type-str (str range-type "/")))
    :else (= range-str media-type-str)))

(defn- negotiate-tuple-format
  "Select best tuple result format based on Accept header.
   Supports exact media types, type/* ranges, and */* wildcard."
  [accept-header]
  (let [accepted (parse-accept accept-header)]
    (or (some (fn [media]
                (some (fn [{:keys [media-type format]}]
                        (when (media-range-matches? media media-type) format))
                      tuple-formats))
              accepted)
        TupleQueryResultFormat/JSON)))

(defn- negotiate-boolean-format
  "Select best boolean result format based on Accept header.
   Supports exact media types, type/* ranges, and */* wildcard."
  [accept-header]
  (let [accepted (parse-accept accept-header)]
    (or (some (fn [media]
                (some (fn [{:keys [media-type format]}]
                        (when (media-range-matches? media media-type) format))
                      boolean-formats))
              accepted)
        BooleanQueryResultFormat/JSON)))

(defn- negotiate-rdf-format
  "Select best RDF format based on Accept header.
   Supports exact media types, type/* ranges, and */* wildcard."
  [accept-header]
  (let [accepted (parse-accept accept-header)]
    (or (some (fn [media]
                (some (fn [{:keys [media-type format]}]
                        (when (media-range-matches? media media-type) format))
                      rdf-formats))
              accepted)
        RDFFormat/TURTLE)))

(defn- format->content-type
  "Get the primary MIME type string for an RDF4J format object."
  [fmt]
  (cond
    (instance? TupleQueryResultFormat fmt)
    (-> ^TupleQueryResultFormat fmt .getDefaultMIMEType)

    (instance? BooleanQueryResultFormat fmt)
    (-> ^BooleanQueryResultFormat fmt .getDefaultMIMEType)

    (instance? RDFFormat fmt)
    (-> ^RDFFormat fmt .getDefaultMIMEType)

    :else "application/octet-stream"))

;; ---------------------------------------------------------------------------
;; Query Extraction
;; ---------------------------------------------------------------------------

(defn- extract-query
  "Extract SPARQL query string from a Ring request.
   Supports:
     - GET with ?query= parameter
     - POST with application/x-www-form-urlencoded (query parameter)
     - POST with application/sparql-query body
     - POST with application/sparql-update body"
  [request]
  (let [method (:request-method request)
        content-type (get-in request [:headers "content-type"] "")
        params (:params request)]
    (cond
      ;; GET with query parameter
      (= method :get)
      (or (get params "query")
          (get params :query))

      ;; POST with URL-encoded form (query or update parameter)
      (and (= method :post)
           (str/starts-with? content-type "application/x-www-form-urlencoded"))
      (or (get params "query")
          (get params "update"))

      ;; POST with SPARQL query body
      (and (= method :post)
           (str/starts-with? content-type "application/sparql-query"))
      (slurp (:body request))

      ;; POST with SPARQL update body
      (and (= method :post)
           (str/starts-with? content-type "application/sparql-update"))
      (slurp (:body request))

      ;; POST with no content type — try params then body
      (= method :post)
      (or (get params "query")
          (get params "update")
          (when (:body request) (slurp (:body request)))))))

(defn- update-request?
  "Check if the request is a SPARQL Update (not query)."
  [request]
  (let [content-type (get-in request [:headers "content-type"] "")
        params (:params request)]
    (or (str/starts-with? content-type "application/sparql-update")
        (and (get params "update")
             (not (get params "query"))))))

;; ---------------------------------------------------------------------------
;; Query Execution & Serialization
;; ---------------------------------------------------------------------------

(defn- execute-tuple-query
  "Execute a SELECT query and serialize results."
  [^TupleQuery query accept-header]
  (let [fmt (negotiate-tuple-format accept-header)
        baos (ByteArrayOutputStream.)
        writer (QueryResultIO/createWriter fmt baos)]
    ;; evaluate(handler) streams results through the writer
    (.evaluate query writer)
    {:status 200
     :headers {"Content-Type" (str (format->content-type fmt) ";charset=utf-8")}
     :body (.toByteArray baos)}))

(defn- execute-graph-query
  "Execute a CONSTRUCT/DESCRIBE query and serialize results."
  [^GraphQuery query accept-header]
  (let [fmt (negotiate-rdf-format accept-header)
        baos (ByteArrayOutputStream.)
        writer (Rio/createWriter ^RDFFormat fmt baos)]
    ;; evaluate(handler) streams statements through the RDF writer
    (.evaluate query writer)
    {:status 200
     :headers {"Content-Type" (str (format->content-type fmt) ";charset=utf-8")}
     :body (.toByteArray baos)}))

(defn- execute-boolean-query
  "Execute an ASK query and serialize results."
  [^BooleanQuery query accept-header]
  (let [fmt (negotiate-boolean-format accept-header)
        result (.evaluate query)
        baos (ByteArrayOutputStream.)
        writer (QueryResultIO/createBooleanWriter fmt baos)]
    (.handleBoolean writer result)
    {:status 200
     :headers {"Content-Type" (str (format->content-type fmt) ";charset=utf-8")}
     :body (.toByteArray baos)}))

(defn- execute-update
  "Execute a SPARQL Update operation."
  [^Update update]
  (.execute update)
  {:status 200
   :headers {"Content-Type" "text/plain;charset=utf-8"}
   :body "Update successful"})

;; ---------------------------------------------------------------------------
;; Ring Handlers
;; ---------------------------------------------------------------------------

(def default-server-options
  "Default security posture for the SPARQL endpoint.
   Read-only unless updates are explicitly enabled — a form-encoded POST is a
   CORS 'simple request', so any web page could otherwise fire a destructive
   `DELETE WHERE { ?s ?p ?o }` at a reachable server (finding C4)."
  {:allow-updates false   ; SPARQL Update and Graph Store writes rejected with 403 unless true
   :auth-token    nil     ; when set, updates require `Authorization: Bearer <token>`
   :cors-origin   "*"     ; Access-Control-Allow-Origin value
   ;; Graph Store writes (PUT/POST) load through rama-sail.bulk, which needs the
   ;; cluster (IPC or cluster manager) and module name; without them they are 501.
   :cluster       nil
   :module-name   nil})

(defn- authorized-update?
  "An update is authorized only when updates are enabled and, if an auth token
   is configured, the request carries a matching Bearer token. A configured
   token is a non-simple request header, so a cross-site simple POST cannot
   supply it — closing the CSRF hole even when updates are enabled."
  [request {:keys [allow-updates auth-token]}]
  (and allow-updates
       (or (nil? auth-token)
           (= (get-in request [:headers "authorization"])
              (str "Bearer " auth-token)))))

(defn make-sparql-handler
  "Create the SPARQL Protocol Ring handler.
   Takes a SailRepository that must already be initialized and a server-options
   map (see `default-server-options`)."
  ([^SailRepository repo] (make-sparql-handler repo default-server-options))
  ([^SailRepository repo options]
   (let [{:keys [allow-updates] :as opts} (merge default-server-options options)]
     (fn [request]
       (let [query-str (extract-query request)
             accept (get-in request [:headers "accept"] "*/*")]
         (cond
           (str/blank? query-str)
           {:status 400
            :headers {"Content-Type" "text/plain;charset=utf-8"}
            :body "Missing query parameter. Use ?query= or POST with application/sparql-query body."}

           ;; SPARQL Update requested but updates are disabled (read-only default)
           (and (update-request? request) (not allow-updates))
           {:status 403
            :headers {"Content-Type" "text/plain;charset=utf-8"}
            :body "SPARQL Update is disabled. Server is read-only; start with --allow-updates to enable."}

           ;; Updates enabled but this request is not authorized (missing/wrong token)
           (and (update-request? request) (not (authorized-update? request opts)))
           {:status 401
            :headers {"Content-Type" "text/plain;charset=utf-8"
                      "WWW-Authenticate" "Bearer"}
            :body "Unauthorized. SPARQL Update requires a valid Bearer token."}

           :else
           (let [conn (.getConnection repo)]
             (try
               (if (update-request? request)
                 ;; SPARQL Update (authorized above)
                 (let [update (.prepareUpdate conn QueryLanguage/SPARQL query-str)]
                   (execute-update update))
                 ;; SPARQL Query — detect type by preparing it
                 (let [query (.prepareQuery conn QueryLanguage/SPARQL query-str)]
                   (cond
                     (instance? TupleQuery query)
                     (execute-tuple-query query accept)

                     (instance? GraphQuery query)
                     (execute-graph-query query accept)

                     (instance? BooleanQuery query)
                     (execute-boolean-query query accept)

                     :else
                     {:status 400
                      :headers {"Content-Type" "text/plain;charset=utf-8"}
                      :body "Unsupported query type."})))
               (catch org.eclipse.rdf4j.query.MalformedQueryException e
                 (log/warn "Malformed SPARQL query:" (.getMessage e))
                 {:status 400
                  :headers {"Content-Type" "text/plain;charset=utf-8"}
                  :body (str "Malformed query: " (.getMessage e))})
               (catch org.eclipse.rdf4j.query.QueryInterruptedException e
                 (log/warn "Query timeout:" (.getMessage e))
                 ;; 503, not 408: the client's request was not itself slow to
                 ;; arrive; the server gave up evaluating it (server-side condition).
                 {:status 503
                  :headers {"Content-Type" "text/plain;charset=utf-8"}
                  :body "Query execution timed out."})
               (catch Exception e
                 (log/error e "SPARQL query execution error")
                 {:status 500
                  :headers {"Content-Type" "text/plain;charset=utf-8"}
                  :body (str "Internal error: " (.getMessage e))})
               (finally
                 (.close conn))))))))))

;; ---------------------------------------------------------------------------
;; SPARQL Graph Store HTTP Protocol (indirect graph identification)
;; ---------------------------------------------------------------------------

(def ^:private graph-store-upload-formats
  "Media types a PUT/POST body may have. Triple formats only: the request names
   the graph, and the protocol does not define a quad payload. Listed rather
   than looked up with Rio, which also maps text/plain to N-Triples: text/plain
   is a CORS simple-request type, so a cross-site page could send it without a
   preflight."
  {"text/turtle"           RDFFormat/TURTLE
   "application/x-turtle"  RDFFormat/TURTLE
   "application/n-triples" RDFFormat/NTRIPLES
   "application/rdf+xml"   RDFFormat/RDFXML})

(defn- text-response [status body]
  {:status status
   :headers {"Content-Type" "text/plain;charset=utf-8"}
   :body body})

(defn- graph-store-target
  "The graph a Graph Store request names, from `?graph=<IRI>` or `?default`:
   {:ctx Resource (nil for the default graph) :ctx-str canonical string
    :iri string (nil for the default graph)}, or {:error response}."
  [request]
  (let [params (:query-params request)
        graph (get params "graph")
        default? (contains? params "default")]
    (cond
      (and graph default?)
      {:error (text-response 400 "Give either ?graph=<IRI> or ?default, not both.")}

      (and (nil? graph) (not default?))
      {:error (text-response 400 (str "Name the graph with ?graph=<IRI> or ?default. "
                                      "POST to the store itself (a new graph with a "
                                      "server-chosen IRI) is not supported."))}

      default?
      {:ctx nil :ctx-str ser/DEFAULT-CONTEXT-VAL :iri nil}

      :else
      (let [absolute? (try (.isAbsolute (ParsedIRI. ^String graph))
                           (catch java.net.URISyntaxException _ false))]
        (if absolute?
          (let [iri (.createIRI ser/VF ^String graph)]
            {:ctx iri :ctx-str (ser/val->str iri) :iri graph})
          {:error (text-response 400 (str "?graph must be an absolute IRI, got: " graph))})))))

(defn- contexts-array
  ^"[Lorg.eclipse.rdf4j.model.Resource;" [ctx]
  (into-array Resource [ctx]))

(defn- graph-exists?
  "Whether the graph has a statement. A quad store has no empty graphs, so an
   empty named graph does not exist. The default graph always exists."
  [^RepositoryConnection rc {:keys [ctx]}]
  (or (nil? ctx)
      (let [^Resource s nil ^IRI p nil ^Value o nil]
        (.hasStatement rc s p o false (contexts-array ctx)))))

(defn- upload-format
  "The RDFFormat of the request body from its Content-Type, or nil."
  ^RDFFormat [request]
  (some-> (get-in request [:headers "content-type"])
          (str/split #";") first str/trim str/lower-case
          graph-store-upload-formats))

(defn- request-base-iri
  "Base IRI for relative IRIs in a body: the graph IRI, or for the default graph
   the request URL without its query."
  [request {:keys [iri]}]
  (or iri
      (str (name (or (:scheme request) :http)) "://"
           (or (get-in request [:headers "host"])
               (str (or (:server-name request) "localhost")
                    (when-let [port (:server-port request)] (str ":" port))))
           (:uri request))))

(defn- load-into-graph!
  "Parse `in` as `fmt` and append every triple to graph `ctx-str` through the
   bulk loader `ldr`. Throws RDFParseException on a malformed body; the chunks
   appended before the error stay (@(:count ldr) says how many quads)."
  [ldr ^InputStream in ^RDFFormat fmt ^String base ctx-str]
  (let [parser (bulk/create-parser fmt)]
    (.setRDFHandler parser
                    (proxy [AbstractRDFHandler] []
                      (handleStatement [^Statement st]
                        (bulk/add-quad! ldr [(ser/val->str (.getSubject st))
                                             (ser/val->str (.getPredicate st))
                                             (ser/val->str (.getObject st))
                                             ctx-str]))))
    (.parse parser in base)))

(defn- validate-body!
  "Parse `file` as `fmt` without storing anything. Throws RDFParseException."
  [^File file ^RDFFormat fmt ^String base]
  (let [parser (bulk/create-parser fmt)]
    (.setRDFHandler parser (proxy [AbstractRDFHandler] []))
    (with-open [in (io/input-stream file)]
      (.parse parser in base))))

(defn- parse-error-response [^RDFFormat fmt ^Exception e appended]
  (text-response 400 (str "Could not parse the request body as " (.getName fmt) ": "
                          (.getMessage e)
                          (when (pos? appended)
                            (str "\n" appended " triples from before the error were added.")))))

(defn- graph-store-get [^SailRepository repo request target]
  (with-open [rc (.getConnection repo)]
    (if-not (graph-exists? rc target)
      (text-response 404 (str "No graph " (:iri target) "."))
      (let [fmt (negotiate-rdf-format (get-in request [:headers "accept"] "*/*"))
            baos (ByteArrayOutputStream.)]
        (.export rc (Rio/createWriter ^RDFFormat fmt baos) (contexts-array (:ctx target)))
        {:status 200
         :headers {"Content-Type" (str (format->content-type fmt) ";charset=utf-8")}
         :body (.toByteArray baos)}))))

(defn- graph-store-delete [^SailRepository repo {:keys [cluster module-name]} target]
  (with-open [rc (.getConnection repo)]
    (if-not (graph-exists? rc target)
      (text-response 404 (str "No graph " (:iri target) "."))
      (do
        ;; A clear outside a transaction is its own commit (one :commit record).
        (.clear rc (contexts-array (:ctx target)))
        (bulk/await-applied! cluster module-name)
        {:status 204 :headers {}}))))

(defn- graph-store-post
  "Add the body's triples to the graph, streaming: the body is never held in
   memory. A malformed body is a 400, and the chunks appended before the parse
   error stay; the response says how many triples that was."
  [^SailRepository repo {:keys [cluster module-name]} request target ^RDFFormat fmt]
  (let [existed? (with-open [rc (.getConnection repo)] (graph-exists? rc target))
        ldr (bulk/loader cluster module-name)]
    (try
      (with-open [^InputStream in (or (:body request) (java.io.ByteArrayInputStream. (byte-array 0)))]
        (load-into-graph! ldr in fmt (request-base-iri request target) (:ctx-str target)))
      (let [{:keys [count]} (bulk/finish! ldr)]
        (bulk/await-applied! cluster module-name)
        (log/info "Graph Store POST" (or (:iri target) "default graph") ":" count "triples")
        {:status (if (and (not existed?) (pos? count)) 201 204) :headers {}})
      (catch RDFParseException e
        (let [appended @(:count ldr)]
          (when (pos? appended) (bulk/await-applied! cluster module-name))
          (parse-error-response fmt e appended))))))

(defn- graph-store-put
  "Replace the graph with the body's triples. The body is spooled to a temp file
   and parsed once before the graph is touched, so a malformed body is a 400
   that changes nothing. Then the graph is cleared and the file loaded; the
   clear is a commit record ahead of the load's, and the indexer applies them in
   order, so readers see the old graph, then an empty one filling up."
  [^SailRepository repo {:keys [cluster module-name]} request target ^RDFFormat fmt]
  (let [tmp (File/createTempFile "rama-sail-graph-put-" ".rdf")
        base (request-base-iri request target)]
    (try
      (with-open [^InputStream in (or (:body request) (java.io.ByteArrayInputStream. (byte-array 0)))]
        (io/copy in tmp))
      (if-let [parse-error (try (validate-body! tmp fmt base) nil
                                (catch RDFParseException e e))]
        (parse-error-response fmt parse-error 0)
        (let [existed? (with-open [rc (.getConnection repo)]
                         (let [e? (graph-exists? rc target)]
                           (when e? (.clear rc (contexts-array (:ctx target))))
                           e?))
              ldr (bulk/loader cluster module-name)
              _ (with-open [in (io/input-stream tmp)]
                  (load-into-graph! ldr in fmt base (:ctx-str target)))
              {:keys [count]} (bulk/finish! ldr)]
          (bulk/await-applied! cluster module-name)
          (log/info "Graph Store PUT" (or (:iri target) "default graph") ":" count "triples")
          {:status (if (and (not existed?) (pos? count)) 201 204) :headers {}}))
      (finally
        (.delete tmp)))))

(defn- write-denied-response
  "nil when a write is allowed, else the 403 (writes disabled) or 401 (missing
   or wrong Bearer token) response. `what` names the operation in the message."
  [request {:keys [allow-updates] :as opts} what]
  (cond
    (not allow-updates)
    (text-response 403 (str what " is disabled. Server is read-only; start with --allow-updates to enable."))

    (not (authorized-update? request opts))
    (assoc-in (text-response 401 (str "Unauthorized. " what " requires a valid Bearer token."))
              [:headers "WWW-Authenticate"] "Bearer")))

(defn make-graph-store-handler
  "Ring handler for the SPARQL 1.1 Graph Store HTTP Protocol, indirect
   identification: `?graph=<IRI>` or `?default` names the graph.

     GET / HEAD - the graph, in the format the Accept header asks for (Turtle by
                  default). 404 for a named graph with no triples.
     PUT        - replace the graph with the body (201 if it did not exist, else 204)
     POST       - add the body to the graph (201 if it did not exist, else 204)
     DELETE     - drop the graph (204; 404 for a named graph with no triples)

   A body is Turtle, N-Triples or RDF/XML (415 otherwise). Writes are gated like
   SPARQL Update (`:allow-updates`, `:auth-token`), go through rama-sail.bulk,
   and return once the indexer has applied them, so a query sent after the
   response sees the change. Writes to one graph are serialized within this
   server; they are not ordered against other writers' commits to it."
  ([^SailRepository repo] (make-graph-store-handler repo default-server-options))
  ([^SailRepository repo options]
   (let [opts (merge default-server-options options)
         ;; One lock per graph: two PUTs to the same graph would otherwise
         ;; interleave their clear and load records.
         graph-locks (ConcurrentHashMap.)
         lock-for (fn [ctx-str]
                    (.computeIfAbsent graph-locks ctx-str
                                      (reify Function (apply [_ _] (Object.)))))]
     (fn [request]
       (let [method (:request-method request)
             {:keys [error] :as target} (graph-store-target request)
             write? (contains? #{:put :post :delete} method)
             denied (when write? (write-denied-response request opts "Graph Store write"))]
         (cond
           (not (contains? #{:get :head :put :post :delete} method))
           (assoc-in (text-response 405 "Method not allowed.")
                     [:headers "Allow"] "GET, HEAD, PUT, POST, DELETE, OPTIONS")

           error error

           denied denied

           (and write? (not (and (:cluster opts) (:module-name opts))))
           (text-response 501 "Graph Store writes are not configured on this server (no cluster handle).")

           (and (#{:put :post} method) (nil? (upload-format request)))
           (text-response 415 (str "Unsupported Content-Type "
                                   (pr-str (get-in request [:headers "content-type"]))
                                   ". Send text/turtle, application/n-triples or application/rdf+xml."))

           :else
           (try
             (case method
               :get    (graph-store-get repo request target)
               :head   (dissoc (graph-store-get repo request target) :body)
               :delete (locking (lock-for (:ctx-str target))
                         (graph-store-delete repo opts target))
               :post   (locking (lock-for (:ctx-str target))
                         (graph-store-post repo opts request target (upload-format request)))
               :put    (locking (lock-for (:ctx-str target))
                         (graph-store-put repo opts request target (upload-format request))))
             (catch org.eclipse.rdf4j.query.QueryInterruptedException e
               (log/warn "Graph Store request timed out:" (.getMessage e))
               (text-response 503 "Request timed out."))
             (catch Exception e
               (log/error e "Graph Store request error")
               (text-response 500 (str "Internal error: " (.getMessage e)))))))))))

;; ---------------------------------------------------------------------------
;; Middleware
;; ---------------------------------------------------------------------------

(defn wrap-cors
  "Add CORS headers to allow cross-origin requests from gdotv and browsers.
   `cors-origin` is the Access-Control-Allow-Origin value (default \"*\"). Set a
   specific origin when SPARQL Update is enabled so a wildcard does not expose
   the mutating endpoint to arbitrary web pages (finding C4)."
  ([handler] (wrap-cors handler "*"))
  ([handler cors-origin]
   (let [cors-headers {"Access-Control-Allow-Origin"  cors-origin
                       "Access-Control-Allow-Methods" "GET, HEAD, POST, PUT, DELETE, OPTIONS"
                       "Access-Control-Allow-Headers" "Content-Type, Accept, Authorization"}]
     (fn [request]
       (if (= (:request-method request) :options)
         ;; Preflight
         {:status 204
          :headers (assoc cors-headers "Access-Control-Max-Age" "86400")}
         ;; Normal request
         (update (handler request) :headers merge cors-headers))))))

(defn wrap-request-logging
  "Log incoming SPARQL requests."
  [handler]
  (fn [request]
    (let [start (System/currentTimeMillis)
          response (handler request)
          elapsed (- (System/currentTimeMillis) start)]
      (log/info (str (:request-method request) " " (:uri request)
                     " → " (:status response) " (" elapsed "ms)"))
      response)))

;; ---------------------------------------------------------------------------
;; Server Lifecycle
;; ---------------------------------------------------------------------------

(defn build-app
  "Build the full Ring application with middleware.
   `options` (see `default-server-options`) controls update authorization and
   the CORS origin; defaults to a read-only, wildcard-CORS posture."
  ([^SailRepository repo] (build-app repo default-server-options))
  ([^SailRepository repo options]
   (let [opts (merge default-server-options options)
         sparql-handler (make-sparql-handler repo opts)
         graph-store-handler (make-graph-store-handler repo opts)]
     (-> (fn [request]
           (case (:uri request)
             "/sparql"  (sparql-handler request)
             ;; /rdf-graphs/service is where RDF4J's server and clients look for it
             ("/data" "/rdf-graphs/service") (graph-store-handler request)
             "/health"  {:status 200
                         :headers {"Content-Type" "text/plain;charset=utf-8"}
                         :body "OK"}
             "/metrics" (try
                          {:status 200
                           :headers {"Content-Type" "text/plain; version=0.0.4; charset=utf-8"}
                           :body (metrics/metrics-text)}
                          (catch Exception e
                            (log/error e "Error serving metrics")
                            {:status 500
                             :headers {"Content-Type" "text/plain;charset=utf-8"}
                             :body "Internal error"}))
             "/"        {:status 200
                         :headers {"Content-Type" "text/plain;charset=utf-8"}
                         :body "Rama Sail SPARQL Endpoint. Query at /sparql\n\nEndpoints:\n  /sparql  - SPARQL Protocol\n  /data    - SPARQL Graph Store Protocol (?graph=<IRI> or ?default)\n  /health  - Health check\n  /metrics - Prometheus metrics"}
             {:status 404
              :headers {"Content-Type" "text/plain;charset=utf-8"}
              :body "Not found. SPARQL endpoint is at /sparql"}))
         wrap-params
         (wrap-cors (:cors-origin opts))
         wrap-request-logging))))

(defn start-sparql-server!
  "Start the SPARQL Protocol HTTP server.
   Takes a SailRepository, port number, and optional server-options map
   (see `default-server-options`).
   Returns the Jetty server instance."
  ([^SailRepository repo port] (start-sparql-server! repo port default-server-options))
  ([^SailRepository repo port options]
   (let [app (build-app repo options)]
     (log/info (str "Starting SPARQL endpoint on port " port "..."))
     (jetty/run-jetty app {:port port :join? false}))))

(defn stop-sparql-server!
  "Stop the Jetty server."
  [^org.eclipse.jetty.server.Server server]
  (when server
    (.stop server)
    (log/info "SPARQL endpoint stopped.")))

;; ---------------------------------------------------------------------------
;; CLI Entry Point
;; ---------------------------------------------------------------------------

(defn- parse-long-arg
  "parse-long but fail fast with a clear message instead of NPE/nil on bad input."
  [flag val]
  (or (and val (parse-long val))
      (throw (ex-info (str "Flag " flag " requires an integer value, got: " (pr-str val)) {}))))

(defn- parse-args
  "Parse CLI arguments into a config map.
   Value flags consume the next arg; `--allow-updates` and `--sync-commits`
   are boolean flags."
  [args]
  (loop [args (seq args)
         config {:mode "ipc" :port 7200 :rama-port 1973
                 :allow-updates false :sync-commits false
                 :auth-token nil :cors-origin "*"}]
    (if-not args
      config
      (let [[flag val & more] args]
        (case flag
          "--port"          (recur more (assoc config :port (parse-long-arg flag val)))
          "--mode"          (recur more (assoc config :mode val))
          "--host"          (recur more (assoc config :host val))
          "--rama-port"     (recur more (assoc config :rama-port (parse-long-arg flag val)))
          "--allow-updates" (recur (next args) (assoc config :allow-updates true))
          "--sync-commits"  (recur (next args) (assoc config :sync-commits true))
          "--auth-token"    (recur more (assoc config :auth-token val))
          "--cors-origin"   (recur more (assoc config :cors-origin val))
          ;; skip unknown flags (advance by one)
          (recur (next args) config))))))

(defn -main [& args]
  (let [config (parse-args args)
        _ (println "Rama Sail SPARQL Endpoint")
        _ (println (str "Mode: " (:mode config) ", Port: " (:port config)))
        conn-state (case (:mode config)
                     "ipc" (do
                             (println "Starting IPC cluster...")
                             (conn/start-ipc! {:sync-commits (:sync-commits config)}))
                     "cluster" (do
                                 (println (str "Connecting to cluster at "
                                               (or (:host config) "localhost") ":"
                                               (:rama-port config) "..."))
                                 (conn/start-cluster!
                                  {:host (or (:host config) "localhost")
                                   :port (:rama-port config)
                                   :sync-commits (:sync-commits config)})))
        repo (:repo conn-state)
        server-options {:allow-updates (:allow-updates config)
                        :auth-token    (:auth-token config)
                        :cors-origin   (:cors-origin config)
                        :cluster       (or (:ipc conn-state) (:manager conn-state))
                        :module-name   conn/module-name}
        server (start-sparql-server! repo (:port config) server-options)]

    ;; Surface the security posture and warn on the risky combination:
    ;; writable + wildcard CORS + no token = any web page can mutate the store.
    (println (str "Updates: " (if (:allow-updates config) "ENABLED" "disabled (read-only)")))
    (println (str "SPARQL UPDATE: " (if (:sync-commits config)
                                      "returns once the change is visible (--sync-commits)"
                                      "returns before the change is visible (add --sync-commits to wait)")))
    (when (:allow-updates config)
      (if (:auth-token config)
        (println "Update auth: Bearer token required")
        (println "Update auth: NONE — anyone who can reach this port can modify data"))
      (when (and (= "*" (:cors-origin config)) (not (:auth-token config)))
        (println "WARNING: updates enabled with wildcard CORS and no --auth-token; any web")
        (println "         page can issue mutating requests. Set --auth-token and/or --cors-origin.")))
    (println (str "SPARQL endpoint ready at http://localhost:" (:port config) "/sparql"))
    (println (str "Graph Store at http://localhost:" (:port config) "/data?graph=<IRI> or ?default"))
    (println (str "Health check at http://localhost:" (:port config) "/health"))
    (println (str "Prometheus metrics at http://localhost:" (:port config) "/metrics"))
    (println "Connect gdotv as 'Eclipse RDF4J' → localhost:" (:port config))

    ;; Shutdown hook
    (.addShutdownHook
     (Runtime/getRuntime)
     (Thread. ^Runnable
      (fn []
        (println "Shutting down...")
        (stop-sparql-server! server)
        (conn/stop! conn-state))))

    ;; Block main thread
    (.join ^org.eclipse.jetty.server.Server server)))

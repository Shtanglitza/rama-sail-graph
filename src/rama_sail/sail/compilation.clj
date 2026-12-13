(ns ^:no-doc rama-sail.sail.compilation
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [rama-sail.sail.serialization :refer [val->str]]
            [rama-sail.sail.optimization :refer [is-variable? estimate-plan-cardinality get-plan-vars always-bound-vars]])
  (:import [org.eclipse.rdf4j.query.algebra And ArbitraryLengthPath BindingSetAssignment Compare Compare$CompareOp Difference Distinct EmptySet Exists Reduced Filter LeftJoin Not Or TupleExpr StatementPattern Join Projection SingletonSet Union ValueConstant ValueExpr Var QueryRoot Slice ZeroLengthPath
            Extension ExtensionElem MathExpr MathExpr$MathOp Str Coalesce Bound FunctionCall
            Order OrderElem
            Group GroupElem Count Sum Avg Min Max
            If Regex In ListMemberOperator IsURI IsBNode IsLiteral IsNumeric Lang LangMatches Datatype SameTerm
            TripleRef ValueExprTripleRef StatementPattern$Scope
            IsTriple TripleComponent TripleComponent$Role
            QueryModelNode]
           [org.eclipse.rdf4j.query.algebra.helpers AbstractQueryModelVisitor]
           [org.eclipse.rdf4j.query BindingSet]
           [org.eclipse.rdf4j.model IRI]
           [org.eclipse.rdf4j.model.impl BooleanLiteral]))

;;; -----------------------------------------------------------------------------
;;; Query Planner - Plan Compilation
;;; -----------------------------------------------------------------------------

;; Common pattern helpers

(defn compute-join-vars
  "Compute the join variables between two tuple expressions.
   Returns a vector of variable names with '?' prefix.

   Uses getAssuredBindingNames (vars bound in EVERY solution) rather than
   getBindingNames: a shared var that is only possibly bound (e.g. from a
   nested OPTIONAL or UNION branch) cannot serve as a hash-join key — rows
   lacking it must still join per SPARQL compatibility. The executor checks
   compatibility of all remaining shared vars after probing.

   Excludes synthetic constant variables (those starting with '_const_')
   which RDF4J generates for shared constant values in patterns."
  [left-expr right-expr]
  (let [l-vars (set (.getAssuredBindingNames ^TupleExpr left-expr))
        r-vars (set (.getAssuredBindingNames ^TupleExpr right-expr))
        shared-vars (set/intersection l-vars r-vars)
        ;; Filter out RDF4J's synthetic constant variables
        real-vars (remove #(str/starts-with? % "_const_") shared-vars)]
    (vec (map #(str "?" %) real-vars))))

(defn binding-names->vars
  "Convert binding names to variable strings with '?' prefix."
  [binding-names]
  (vec (map #(str "?" %) binding-names)))

;; Forward declarations: value-expr->plan (used by LeftJoin for its condition) and
;; compile-filter (used by Join for a FILTER joined with VALUES)
(declare value-expr->plan compile-filter keyed-right reject-early-filter! reject-outer-bindings!)

(defmulti tuple-expr->plan (fn [^TupleExpr expr] (class expr)))

(defmethod tuple-expr->plan QueryRoot [^QueryRoot expr]
  (tuple-expr->plan (.getArg expr)))

(defmethod tuple-expr->plan Slice [^Slice expr]
  {:op :slice
   :sub-plan (tuple-expr->plan (.getArg expr))
   :offset (.getOffset expr) ; Extract the offset (long)
   :limit (.getLimit expr)})   ; Extract the limit (long)

(defn- rewrite-repeated-vars
  "Rewrite a pattern with repeated variables into a pattern with fresh
   variables plus sameTerm equality filters.

   find-bgp builds bindings positionally with successive assoc, so a later
   occurrence of the same variable would silently overwrite the earlier one
   instead of requiring equality (?x <knows> ?x would match every <knows>
   triple). Renaming later occurrences and filtering with sameTerm preserves
   the equality constraint; the fresh variable is equal to the original term,
   so it cannot distort DISTINCT, and SELECT projection removes it.

   Returns {:pattern {...} :filters [...]}."
  [positions]
  (reduce (fn [{:keys [pattern filters seen]} [k v]]
            (if (and (is-variable? v) (contains? seen v))
              (let [fresh (str v "__rep-" (name k))]
                {:pattern (assoc pattern k fresh)
                 :filters (conj filters {:type :same-term
                                         :left {:type :var :name v}
                                         :right {:type :var :name fresh}})
                 :seen seen})
              {:pattern (assoc pattern k v)
               :filters filters
               :seen (cond-> seen (is-variable? v) (conj v))}))
          {:pattern {} :filters [] :seen #{}}
          positions))

(defmethod tuple-expr->plan StatementPattern [^StatementPattern sp]
  (let [get-val (fn [^Var v]
                  (if (.hasValue v)
                    (val->str (.getValue v)) ;; Constant -> "<http://...>"
                    (str "?" (.getName v)))) ;; Variable -> "?varName"
        s-val (get-val (.getSubjectVar sp))
        p-val (get-val (.getPredicateVar sp))
        o-val (get-val (.getObjectVar sp))
        c-var (.getContextVar sp)
        ;; SPARQL semantics: no GRAPH clause = match ALL contexts (wildcard = nil)
        ;; GRAPH <uri> = match specific context
        ;; GRAPH ?var = match any NAMED context, binding the variable
        c-val (when c-var (get-val c-var))
        {:keys [pattern filters]} (rewrite-repeated-vars
                                   [[:s s-val] [:p p-val] [:o o-val] [:c c-val]])
        ;; GRAPH ?g ranges over named graphs only (SPARQL 1.1 §13.3); RDF4J marks
        ;; it with Scope/NAMED_CONTEXTS. find-bgp itself keeps "variable context =
        ;; every graph incl. default" (the SAIL's getStatements relies on it), so
        ;; the restriction travels as an explicit pattern flag.
        named-only? (and (is-variable? (:c pattern))
                         (= StatementPattern$Scope/NAMED_CONTEXTS (.getScope sp)))
        bgp {:op :bgp :pattern (cond-> pattern
                                 named-only? (assoc :named-graphs-only true))}]
    (if (seq filters)
      {:op :filter
       :sub-plan bgp
       :expr (reduce (fn [acc f] {:type :logic :op :and :left acc :right f})
                     (first filters)
                     (rest filters))}
      bgp)))

(def ^:private ^:dynamic *keep-join-order*
  "True while compiling a property path's step: the module reads the step's
   start from its leftmost pattern and its end from its rightmost, so a join
   there must keep the path's order (see arbitrary-length-path-query-topology)."
  false)

(defn- group-filter
  "`expr` when it is a FILTER of the enclosing group (one that does not open a
   variable scope), else nil."
  [^TupleExpr expr]
  (when (and (instance? Filter expr) (not (.isVariableScopeChange ^Filter expr)))
    expr))

(defn- compile-join [^TupleExpr left ^TupleExpr right]
  (reject-early-filter! left right)
  (reject-outer-bindings! left right)
  (let [left-plan (tuple-expr->plan left)
        right-plan (tuple-expr->plan right)
        join-vars (compute-join-vars left right)
        should-swap? (and (not *keep-join-order*)
                          (< (estimate-plan-cardinality left-plan)
                             (estimate-plan-cardinality right-plan)))]
    (if should-swap?
      {:op :join
       :left right-plan
       :right left-plan
       :join-vars join-vars}
      {:op :join
       :left left-plan
       :right right-plan
       :join-vars join-vars})))

(defmethod tuple-expr->plan Join [^Join j]
  ;; RDF4J's parser applies a FILTER written before an OPTIONAL only to the
  ;; part of the group up to that OPTIONAL: `{ FILTER(f) OPTIONAL {..} VALUES .. }`
  ;; parses as Join(Filter(f, LeftJoin(..)), VALUES). RDF4J's join optimizer
  ;; then usually evaluates VALUES first and passes its bindings into the
  ;; filtered side, so f sees VALUES' variables (it does not when its
  ;; statistics rank a pattern below the VALUES table). Follow that: a group
  ;; FILTER joined with VALUES goes above the join. Filters joined with
  ;; anything else keep RDF4J's parsed scope, as RDF4J evaluates them, and a
  ;; subgroup's FILTER opens a scope and never moves (README, "RDF4J SAIL
  ;; Compliance").
  (let [left (.getLeftArg j)
        right (.getRightArg j)
        lf (when (instance? BindingSetAssignment right) (group-filter left))
        rf (when (instance? BindingSetAssignment left) (group-filter right))]
    (if-let [^Filter f (or lf rf)]
      (let [left (if lf (.getArg f) left)
            right (if rf (.getArg f) right)]
        (compile-filter (compile-join left right) [left right] (.getCondition f)))
      (compile-join left right))))

(defmethod tuple-expr->plan LeftJoin [^LeftJoin j]
  (reject-early-filter! (.getLeftArg j) (.getRightArg j))
  (reject-outer-bindings! (.getLeftArg j) (.getRightArg j))
  (cond-> {:op :left-join
           :left (tuple-expr->plan (.getLeftArg j))
           :right (tuple-expr->plan (.getRightArg j))
           :join-vars (compute-join-vars (.getLeftArg j) (.getRightArg j))}
    (.hasCondition j) (assoc :condition (value-expr->plan (.getCondition j)))))

(defmethod tuple-expr->plan Union [^Union u]
  {:op :union
   :left (tuple-expr->plan (.getLeftArg u))
   :right (tuple-expr->plan (.getRightArg u))})

(defmethod tuple-expr->plan Projection [^Projection p]
  ;; CONSTRUCT (and SELECT (?x AS ?y)) produce ALIASING projections that
  ;; rename source vars (?s -> ?subject). The :project operator only filters
  ;; variables — projecting a name the sub-plan never binds would silently
  ;; return empty rows. Fall back to RDF4J for aliased projections.
  (doseq [^org.eclipse.rdf4j.query.algebra.ProjectionElem elem
          (.getElements (.getProjectionElemList p))]
    (let [alias (.orElse (.getProjectionAlias elem) nil)]
      (when (and alias (not= alias (.getName elem)))
        (throw (UnsupportedOperationException.
                (str "RamaSail does not yet support aliasing projections: "
                     (.getName elem) " AS " alias))))))
  {:op :project
   :vars (binding-names->vars (.getBindingNames p))
   :sub-plan (tuple-expr->plan (.getArg p))})

(defmethod tuple-expr->plan Distinct [^Distinct d]
  {:op :distinct
   :sub-plan (tuple-expr->plan (.getArg d))})

(defmethod tuple-expr->plan Reduced [^Reduced r]
  ;; Reduced is a weaker form of Distinct — treat identically
  {:op :distinct
   :sub-plan (tuple-expr->plan (.getArg r))})

(defmethod tuple-expr->plan BindingSetAssignment [^BindingSetAssignment bsa]
  (let [var-names (vec (.getBindingNames bsa))
        bindings  (vec (for [^BindingSet bs (.getBindingSets bsa)]
                         (into {}
                               (for [name var-names
                                     :let [value (.getValue bs name)]
                                     :when value]
                                 [(str "?" name) (val->str value)]))))]
    {:op :values
     :vars (mapv #(str "?" %) var-names)
     :bindings bindings}))

(defmethod tuple-expr->plan TripleRef [^TripleRef _]
  ;; rama-sail.sail.triple-refs/pair-triple-refs turns every TripleRef that a
  ;; group member binds into filters and binds before compilation. One left
  ;; over has no pattern that binds its triple term.
  (throw (UnsupportedOperationException.
          "RamaSail does not support a triple-term pattern whose triple term no other pattern binds")))

(defmethod tuple-expr->plan SingletonSet [^SingletonSet _]
  ;; SingletonSet produces exactly one empty binding row — the identity for joins.
  ;; Used internally by RDF4J (e.g., in BIND without a preceding pattern).
  {:op :singleton})

(defmethod tuple-expr->plan EmptySet [^EmptySet _]
  ;; EmptySet produces zero rows — used for contradictions or pruned branches.
  {:op :empty})

(defn- reject-graph-scoped-path!
  "Property-path topologies (:zero-length-path / :arbitrary-length-path)
   carry no graph: inside GRAPH <g> / GRAPH ?g they would range over every
   graph (incl. the default graph) and drop the ?g binding. Fall back to
   RDF4J for graph-scoped paths until the topologies thread a context."
  [^Var context-var]
  (when context-var
    (throw (UnsupportedOperationException.
            "RamaSail does not yet support property paths inside GRAPH"))))

(defmethod tuple-expr->plan ZeroLengthPath [^ZeroLengthPath zlp]
  ;; :p? path — matches zero-length (subject = object) or one step.
  ;; RDF4J represents :p? as Union(ZeroLengthPath, StatementPattern).
  ;; ZeroLengthPath alone just binds subject=object for all subjects in the store.
  (let [get-val (fn [^Var v]
                  (if (.hasValue v)
                    (val->str (.getValue v))
                    (str "?" (.getName v))))
        s-val (get-val (.getSubjectVar zlp))
        o-val (get-val (.getObjectVar zlp))]
    (reject-graph-scoped-path! (.getContextVar zlp))
    ;; path-results-to-bindings builds bindings by successive assoc, so a
    ;; shared subject/object variable would be overwritten instead of
    ;; constrained to equality. Fall back to RDF4J for that shape.
    (when (and (is-variable? s-val) (= s-val o-val))
      (throw (UnsupportedOperationException.
              "RamaSail does not yet support zero-length paths with a repeated variable")))
    {:op :zero-length-path
     :subject s-val
     :object o-val}))

(defmethod tuple-expr->plan ArbitraryLengthPath [^ArbitraryLengthPath alp]
  ;; Property path :p+ (minLength=1) or :p* (minLength=0).
  ;; The path expression is typically a StatementPattern for a single predicate.
  (let [get-val (fn [^Var v]
                  (if (.hasValue v)
                    (val->str (.getValue v))
                    (str "?" (.getName v))))
        s-val (get-val (.getSubjectVar alp))
        o-val (get-val (.getObjectVar alp))
        min-length (.getMinLength alp)
        ;; Extract the predicate from the path expression (usually a StatementPattern)
        path-expr (.getPathExpression alp)
        _ (reject-graph-scoped-path! (.getContextVar alp))
        ;; In path order: a swapped join made (:p1/:p2/:p3)* walk from the
        ;; :p3 pattern's subject to the :p1 pattern's object, whenever the
        ;; statistics made :p3 look cheaper.
        step-plan (binding [*keep-join-order* true] (tuple-expr->plan path-expr))]
    ;; Same repeated-variable limitation as ZeroLengthPath (see above).
    (when (and (is-variable? s-val) (= s-val o-val))
      (throw (UnsupportedOperationException.
              "RamaSail does not yet support property paths with a repeated variable")))
    {:op :arbitrary-length-path
     :subject s-val
     :object o-val
     :step-plan step-plan
     :min-length min-length}))

(defmethod tuple-expr->plan :default [expr]
  (throw (UnsupportedOperationException.
          (str "RamaSail does not yet support operator: " (.getSimpleName (class expr))))))

;;; -----------------------------------------------------------------------------
;;; Value Expression Planner
;;; -----------------------------------------------------------------------------

;; Operator mapping tables for O(1) lookup instead of O(n) condp
(def ^:private compare-ops
  {Compare$CompareOp/EQ :eq
   Compare$CompareOp/NE :ne
   Compare$CompareOp/LT :lt
   Compare$CompareOp/LE :le
   Compare$CompareOp/GT :gt
   Compare$CompareOp/GE :ge})

(def ^:private math-ops
  {MathExpr$MathOp/PLUS :plus
   MathExpr$MathOp/MINUS :minus
   MathExpr$MathOp/MULTIPLY :multiply
   MathExpr$MathOp/DIVIDE :divide})

(defmulti value-expr->plan (fn [^ValueExpr expr] (class expr)))

(defmethod value-expr->plan Var [^Var v]
  (if (.hasValue v)
    {:type :const :val (val->str (.getValue v))}
    {:type :var :name (str "?" (.getName v))}))

(defmethod value-expr->plan ValueConstant [^ValueConstant vc]
  {:type :const :val (val->str (.getValue vc))})

(defmethod value-expr->plan Compare [^Compare c]
  {:type :cmp
   :op (get compare-ops (.getOperator c))
   :left (value-expr->plan (.getLeftArg c))
   :right (value-expr->plan (.getRightArg c))})

(defmethod value-expr->plan And [^And a]
  {:type :logic :op :and
   :left (value-expr->plan (.getLeftArg a))
   :right (value-expr->plan (.getRightArg a))})

(defmethod value-expr->plan Or [^Or o]
  {:type :logic :op :or
   :left (value-expr->plan (.getLeftArg o))
   :right (value-expr->plan (.getRightArg o))})

(defmethod value-expr->plan Not [^Not n]
  {:type :logic :op :not
   :arg (value-expr->plan (.getArg n))})

;;; --- BIND Expression Support ---

(defmethod value-expr->plan MathExpr [^MathExpr m]
  {:type :math
   :op (get math-ops (.getOperator m))
   :left (value-expr->plan (.getLeftArg m))
   :right (value-expr->plan (.getRightArg m))})

(defmethod value-expr->plan Str [^Str s]
  {:type :str
   :arg (value-expr->plan (.getArg s))})

(defmethod value-expr->plan Coalesce [^Coalesce c]
  {:type :coalesce
   :args (mapv value-expr->plan (.getArguments c))})

(defmethod value-expr->plan Bound [^Bound b]
  {:type :bound
   :var (str "?" (-> b .getArg .getName))})

;;; --- Aggregate Expression Support ---

(defmethod value-expr->plan Count [^Count c]
  {:type :agg
   :fn :count
   :arg (when (.getArg c) (value-expr->plan (.getArg c)))
   :distinct (.isDistinct c)})

(defmethod value-expr->plan Sum [^Sum s]
  {:type :agg
   :fn :sum
   :arg (value-expr->plan (.getArg s))
   :distinct (.isDistinct s)})

(defmethod value-expr->plan Avg [^Avg a]
  {:type :agg
   :fn :avg
   :arg (value-expr->plan (.getArg a))
   :distinct (.isDistinct a)})

(defmethod value-expr->plan Min [^Min m]
  {:type :agg
   :fn :min
   :arg (value-expr->plan (.getArg m))
   :distinct false})  ;; DISTINCT has no effect on MIN

(defmethod value-expr->plan Max [^Max m]
  {:type :agg
   :fn :max
   :arg (value-expr->plan (.getArg m))
   :distinct false})  ;; DISTINCT has no effect on MAX

(def ^:private triple-functions
  "RDF4J's triple-term functions (rdf:isTriple, rdf:subject, ...), which
   rama-sail.sail.triple-refs uses in place of TripleRef."
  {"http://www.w3.org/1999/02/22-rdf-syntax-ns#isTriple" :is-triple
   "http://www.w3.org/1999/02/22-rdf-syntax-ns#subject" :triple-subject
   "http://www.w3.org/1999/02/22-rdf-syntax-ns#predicate" :triple-predicate
   "http://www.w3.org/1999/02/22-rdf-syntax-ns#object" :triple-object})

(defmethod value-expr->plan FunctionCall [^FunctionCall fc]
  (let [args (.getArgs fc)]
    (if-let [type (and (= 1 (count args)) (triple-functions (.getURI fc)))]
      {:type type :arg (value-expr->plan (first args))}
      ;; The expression evaluator has no general :function-call handler;
      ;; compiling this would make the function silently evaluate to unbound.
      ;; Throw so the adapter falls back to RDF4J's evaluation strategy, which
      ;; implements the full SPARQL function library.
      (throw (UnsupportedOperationException.
              (str "RamaSail does not yet support SPARQL function: " (.getURI fc)))))))

;;; --- Phase 1 SPARQL Functions ---

(defmethod value-expr->plan If [^If expr]
  {:type :if
   :condition (value-expr->plan (.getCondition expr))
   :then (value-expr->plan (.getResult expr))
   :else (value-expr->plan (.getAlternative expr))})

(defmethod value-expr->plan IsURI [^IsURI expr]
  {:type :type-check :check :is-iri :arg (value-expr->plan (.getArg expr))})

(defmethod value-expr->plan IsBNode [^IsBNode expr]
  {:type :type-check :check :is-bnode :arg (value-expr->plan (.getArg expr))})

(defmethod value-expr->plan IsLiteral [^IsLiteral expr]
  {:type :type-check :check :is-literal :arg (value-expr->plan (.getArg expr))})

(defmethod value-expr->plan IsNumeric [^IsNumeric expr]
  {:type :type-check :check :is-numeric :arg (value-expr->plan (.getArg expr))})

(defmethod value-expr->plan Lang [^Lang expr]
  {:type :lang :arg (value-expr->plan (.getArg expr))})

(defmethod value-expr->plan Datatype [^Datatype expr]
  {:type :datatype :arg (value-expr->plan (.getArg expr))})

(defmethod value-expr->plan LangMatches [^LangMatches expr]
  {:type :langmatches
   :left (value-expr->plan (.getLeftArg expr))
   :right (value-expr->plan (.getRightArg expr))})

(defmethod value-expr->plan Regex [^Regex r]
  {:type :regex
   :arg (value-expr->plan (.getArg r))
   :pattern (value-expr->plan (.getPatternArg r))
   :flags (when (.getFlagsArg r) (value-expr->plan (.getFlagsArg r)))})

(defmethod value-expr->plan SameTerm [^SameTerm expr]
  {:type :same-term
   :left (value-expr->plan (.getLeftArg expr))
   :right (value-expr->plan (.getRightArg expr))})

(defmethod value-expr->plan In [^In _expr]
  ;; In is a subquery-based IN operator (not list-based; SPARQL's
  ;; FILTER(?x IN (...)) is parsed as ListMemberOperator). Embedding the live
  ;; RDF4J TupleExpr sub-query in the plan cannot serialize to Rama workers
  ;; and has no evaluator. Throw so the adapter falls back to RDF4J.
  (throw (UnsupportedOperationException.
          "RamaSail does not yet support subquery-based IN expressions")))

(defmethod value-expr->plan ListMemberOperator [^ListMemberOperator expr]
  (let [args (.getArguments expr)]
    {:type :in
     :arg (value-expr->plan (first args))
     :set (mapv value-expr->plan (rest args))}))

;;; --- Triple terms ---

(defmethod value-expr->plan IsTriple [^IsTriple expr]
  ;; isTRIPLE(x)
  {:type :is-triple :arg (value-expr->plan (.getArg expr))})

(defmethod value-expr->plan TripleComponent [^TripleComponent expr]
  ;; SUBJECT(t), PREDICATE(t), OBJECT(t)
  {:type (condp = (.getRole expr)
           TripleComponent$Role/SUBJECT :triple-subject
           TripleComponent$Role/PREDICATE :triple-predicate
           TripleComponent$Role/OBJECT :triple-object)
   :arg (value-expr->plan (.getTripleRefVar expr))})

(defmethod value-expr->plan ValueExprTripleRef [^ValueExprTripleRef expr]
  ;; TRIPLE(?s, ?p, ?o) constructor — builds a triple term from components
  {:type :triple-constructor
   :subject (value-expr->plan (.getSubjectVar expr))
   :predicate (value-expr->plan (.getPredicateVar expr))
   :object (value-expr->plan (.getObjectVar expr))})

;; Fallback for unhandled expressions
(defmethod value-expr->plan :default [expr]
  (throw (UnsupportedOperationException.
          (str "RamaSail: Unsupported ValueExpr: " (class expr)))))

;;; --- Additional tuple-expr->plan methods (require value-expr->plan) ---

;;; --- FILTER, EXISTS / NOT EXISTS, MINUS ---
;;;
;;; `FILTER EXISTS { P }` becomes a :semi-join of the filtered pattern with P,
;;; `FILTER NOT EXISTS { P }` and `MINUS { P }` an anti-join (:anti? true): P runs
;;; once, instead of once per row as in RDF4J's evaluation.
;;;
;;; EXISTS evaluates P with the outer row's values substituted into it. Joining
;;; the outer rows with P's own solutions is the same thing only where P uses an
;;; outer variable after binding it itself (`substitution-safe?`). A FILTER at the
;;; top of P may use any outer variable: it becomes the join's :condition, which
;;; sees both rows, like an OPTIONAL's. Everything else still falls back.

(defn- named-vars
  "The set of `names` without RDF4J's names for constants."
  [names]
  (into #{} (remove #(str/starts-with? % "_const_")) names))

(defn- all-binding-names [exprs]
  (named-vars (mapcat #(.getBindingNames ^TupleExpr %) exprs)))

(defn- always-bound-names
  "Names `expr` binds in every solution. Like RDF4J's getAssuredBindingNames, which
   also counts a variable that is UNDEF in some row of a VALUES table, or that a
   subquery projects but may leave unbound."
  [^TupleExpr expr]
  (condp instance? expr
    BindingSetAssignment (into #{}
                               (filter (fn [^String n] (every? #(some? (.getValue ^BindingSet % n))
                                                               (.getBindingSets ^BindingSetAssignment expr))))
                               (.getBindingNames expr))
    Join (set/union (always-bound-names (.getLeftArg ^Join expr)) (always-bound-names (.getRightArg ^Join expr)))
    LeftJoin (always-bound-names (.getLeftArg ^LeftJoin expr))
    Difference (always-bound-names (.getLeftArg ^Difference expr))
    Union (set/intersection (always-bound-names (.getLeftArg ^Union expr)) (always-bound-names (.getRightArg ^Union expr)))
    Projection (set/intersection (set (.getBindingNames expr)) (always-bound-names (.getArg ^Projection expr)))
    Extension (set/union (always-bound-names (.getArg ^Extension expr))
                         (set/difference (set (.getAssuredBindingNames expr))
                                         (set (.getBindingNames (.getArg ^Extension expr)))))
    Filter (always-bound-names (.getArg ^Filter expr))
    Distinct (always-bound-names (.getArg ^Distinct expr))
    Reduced (always-bound-names (.getArg ^Reduced expr))
    Order (always-bound-names (.getArg ^Order expr))
    Slice (always-bound-names (.getArg ^Slice expr))
    (set (.getAssuredBindingNames expr))))

(defn- assured-binding-names [exprs]
  (named-vars (mapcat always-bound-names exprs)))

(defn- mentioned-vars
  "Names of all variables used anywhere under `node`, subqueries included."
  [^QueryModelNode node]
  (let [names (volatile! #{})]
    (.visit node (proxy [AbstractQueryModelVisitor] []
                   (meetNode [^QueryModelNode n]
                     (cond
                       (instance? Var n) (when-not (.hasValue ^Var n)
                                           (vswap! names conj (.getName ^Var n)))
                       (instance? TupleExpr n) (vswap! names into (.getBindingNames ^TupleExpr n)))
                     (.visitChildren n this))))
    (named-vars @names)))

(defn- nodes
  "All nodes under `root` (included) that are a `cls`."
  [cls ^QueryModelNode root]
  (let [found (volatile! [])]
    (.visit root (proxy [AbstractQueryModelVisitor] []
                   (meetNode [^QueryModelNode n]
                     (when (instance? cls n) (vswap! found conj n))
                     (.visitChildren n this))))
    @found))

(defn- substitution-safe?
  "True when evaluating `expr` by itself and joining the result with a row over
   the variables `outer` finds a match exactly when evaluating it with that
   row's values substituted does. Operators not listed are safe only when they
   use no outer variable."
  [^TupleExpr expr outer]
  (let [;; the outer variables among `names` that `arg` does not always bind
        unbound (fn [names arg]
                  (set/difference (set/intersection names outer) (assured-binding-names [arg])))]
    (condp instance? expr
      StatementPattern true
      BindingSetAssignment true
      Join (and (substitution-safe? (.getLeftArg ^Join expr) outer)
                (substitution-safe? (.getRightArg ^Join expr) outer))
      Union (and (substitution-safe? (.getLeftArg ^Union expr) outer)
                 (substitution-safe? (.getRightArg ^Union expr) outer))
      Filter (and (substitution-safe? (.getArg ^Filter expr) outer)
                  (empty? (unbound (mentioned-vars (.getCondition ^Filter expr)) (.getArg ^Filter expr))))
      ;; A BIND must not target an outer variable, except as triple-refs binds a
      ;; triple term's parts: ?v := IF(BOUND(?v), ?v, part), reported as always
      ;; bound and checked against the part by a filter above.
      Extension (and (substitution-safe? (.getArg ^Extension expr) outer)
                     (empty? (unbound (into #{} (map #(.getName ^ExtensionElem %)) (.getElements ^Extension expr))
                                      expr))
                     (every? (fn [^ExtensionElem elem]
                               (empty? (disj (unbound (mentioned-vars (.getExpr elem)) (.getArg ^Extension expr))
                                             (.getName elem))))
                             (.getElements ^Extension expr)))
      (empty? (set/intersection (mentioned-vars expr) outer)))))

(defn- conjuncts
  "The conditions ANDed together in `condition`."
  [^ValueExpr condition]
  (if (instance? And condition)
    (into (conjuncts (.getLeftArg ^And condition)) (conjuncts (.getRightArg ^And condition)))
    [condition]))

(defn- exists-test
  "{:pattern TupleExpr :anti? bool} when `condition` is EXISTS or NOT EXISTS, else nil."
  [^ValueExpr condition]
  (condp instance? condition
    Exists {:pattern (.getSubQuery ^Exists condition) :anti? false}
    Not (some-> (exists-test (.getArg ^Not condition)) (update :anti? not))
    nil))

(defn- has-minus?
  "True when the group pattern `expr` holds a MINUS, not counting subgroups."
  [expr]
  (condp instance? expr
    Difference true
    Filter (has-minus? (.getArg ^Filter expr))
    Extension (has-minus? (.getArg ^Extension expr))
    Join (or (has-minus? (.getLeftArg ^Join expr)) (has-minus? (.getRightArg ^Join expr)))
    LeftJoin (has-minus? (.getLeftArg ^LeftJoin expr))
    false))

(defn- early-filter?
  "True when `side`, joined with `other`, holds a FILTER of the same group that
   uses a variable only `other` is sure to bind, and that is an EXISTS or comes
   with a MINUS."
  [^TupleExpr side ^TupleExpr other]
  (letfn [(uses-late-var? [^Filter f minus?]
            (let [late (set/difference (all-binding-names [other]) (assured-binding-names [(.getArg f)]))]
              (some #(when-let [node (if-let [test (exists-test %)] (:pattern test) (when minus? %))]
                       (seq (set/intersection (mentioned-vars node) late)))
                    (conjuncts (.getCondition f)))))
          (early? [^TupleExpr expr minus?]
            (condp instance? expr
              Filter (and (group-filter expr)
                          (or (uses-late-var? expr (or minus? (has-minus? (.getArg ^Filter expr))))
                              (early? (.getArg ^Filter expr) minus?)))
              Difference (early? (.getLeftArg ^Difference expr) true)
              Extension (early? (.getArg ^Extension expr) minus?)
              Join (or (early? (.getLeftArg ^Join expr) minus?) (early? (.getRightArg ^Join expr) minus?))
              LeftJoin (or (early? (.getLeftArg ^LeftJoin expr) minus?) (early? (.getRightArg ^LeftJoin expr) minus?))
              false))]
    (early? side false)))

(defn- late-minus?
  "True when `side`, joined with `other`, holds a MINUS whose right side uses a
   variable that its left side may leave unbound and `other` binds, or whose
   sides have no variable in common but for the ones `other` binds."
  [side other]
  (let [others (all-binding-names [other])]
    (some (fn [^Difference d]
            (let [left (.getLeftArg d)
                  right (.getRightArg d)]
              (or (seq (set/intersection (set/difference (mentioned-vars right)
                                                         (assured-binding-names [left]))
                                         others))
                  (and (seq others)
                       (empty? (set/intersection (all-binding-names [left])
                                                 (all-binding-names [right])))))))
          (nodes Difference side))))

(defn- late-exists?
  "True when `side`, joined with `other`, holds an EXISTS filter that uses a
   variable its own group may leave unbound and `other` binds."
  [side other]
  (let [others (all-binding-names [other])]
    (some (fn [^Filter f]
            (and (seq (nodes Exists (.getCondition f)))
                 (seq (set/intersection (set/difference (mentioned-vars (.getCondition f))
                                                        (assured-binding-names [(.getArg f)]))
                                        others))))
          (nodes Filter side))))

(defn- partly-bound-join?
  "True when one of `vars` joins two parts of `args` and one of those may leave it
   unbound (VALUES with UNDEF, OPTIONAL, UNION). RDF4J moves a filter on it down
   to that part and tests it there, before the other part binds it."
  [args vars]
  (let [partly? (fn [side other]
                  (seq (set/intersection vars
                                         (all-binding-names [other])
                                         (set/difference (all-binding-names [side])
                                                         (assured-binding-names [side])))))]
    (or (some (fn [[i j]] (partly? (nth args i) (nth args j)))
              (for [i (range (count args)) j (range (count args)) :when (not= i j)] [i j]))
        (some (fn [arg]
                (or (some (fn [^Join j]
                            (or (partly? (.getLeftArg j) (.getRightArg j))
                                (partly? (.getRightArg j) (.getLeftArg j))))
                          (nodes Join arg))
                    (some (fn [^LeftJoin j] (partly? (.getLeftArg j) (.getRightArg j)))
                          (nodes LeftJoin arg))))
              args))))

(defn- reject-outer-bindings!
  "RDF4J passes a join's bindings into a nested MINUS or EXISTS, so variables bound
   outside its group decide its answer. SPARQL looks only at the group itself.
   We keep RDF4J's answers (README, \"RDF4J SAIL Compliance\")."
  [left right]
  (when (or (late-minus? left right) (late-minus? right left))
    (throw (UnsupportedOperationException.
            "RamaSail leaves MINUS that depends on a variable bound outside its group to RDF4J")))
  (when (or (late-exists? left right) (late-exists? right left))
    (throw (UnsupportedOperationException.
            "RamaSail leaves EXISTS that uses a variable bound outside its group to RDF4J"))))

(defn- rdf4j-ignores-outer?
  "True when RDF4J answers EXISTS differently from a join with the outer row, for
   which SPARQL asks: it takes sameTerm, and = with an IRI, on a variable the
   pattern does not bind (`own-vars`) for false, and does not compare a VALUES
   table of one row with the `outer` variables. We keep RDF4J's answers."
  [^TupleExpr pattern conditions own-vars outer]
  (let [foreign? (fn [node] (seq (set/difference (mentioned-vars node) own-vars)))
        iri? (fn [e] (and (instance? ValueConstant e) (instance? IRI (.getValue ^ValueConstant e))))]
    (or (some (fn [condition]
                (or (some foreign? (nodes SameTerm condition))
                    (some (fn [^Compare c]
                            (and (or (iri? (.getLeftArg c)) (iri? (.getRightArg c))) (foreign? c)))
                          (nodes Compare condition))))
              conditions)
        (some (fn [^BindingSetAssignment b]
                (and (= 1 (count (seq (.getBindingSets b))))
                     (seq (set/intersection outer (set (.getBindingNames b))))))
              (nodes BindingSetAssignment pattern)))))

(defn- reject-early-filter!
  "A FILTER of a group sees all the group's variables, but RDF4J's parser puts
   one written before an OPTIONAL or a MINUS below the patterns that follow (see
   the Join method), where a variable they bind is still unbound. RDF4J's own
   evaluation usually has the value there. Groups with EXISTS or MINUS are left
   to it when that matters."
  [left right]
  (when (or (early-filter? left right) (early-filter? right left))
    (throw (UnsupportedOperationException.
            "RamaSail does not yet support EXISTS before an OPTIONAL, or FILTER before a MINUS, when a later pattern binds a variable it uses"))))

(defn- and-exprs [exprs]
  (reduce (fn [l r] {:type :logic :op :and :left l :right r}) exprs))

(defn- semi-join-node [left right join-vars condition anti?]
  (cond-> {:op :semi-join :left left :right right :join-vars join-vars :anti? anti?}
    condition (assoc :condition condition)))

(defn- with-keyed-right
  "The :semi-join `node` with a :keyed (see `keyed-right`) when it has join variables.
   `one?`: a single right row per key decides."
  [node one?]
  (if (seq (:join-vars node))
    (assoc node :keyed (keyed-right (:right node) (:join-vars node) one?))
    (dissoc node :keyed)))

(defn- shared-assured-vars
  "Hash keys of a semi-join, as in compute-join-vars."
  [left-exprs right]
  (mapv #(str "?" %) (set/intersection (assured-binding-names left-exprs) (assured-binding-names [right]))))

(defn- compile-exists
  "`sub-plan`, the plan of the join of `args`, reduced to the rows for which
   `pattern` has a match (none with `anti?`)."
  [sub-plan args {:keys [^TupleExpr pattern anti?]}]
  (let [outer (all-binding-names args)
        [^TupleExpr inner conditions] (loop [p pattern conditions []]
                                        (if (instance? Filter p)
                                          (recur (.getArg ^Filter p) (into conditions (conjuncts (.getCondition ^Filter p))))
                                          [p conditions]))
        own-vars (assured-binding-names [inner])
        ;; filters on the pattern's own variables run inside it, the others on the joined row
        inside? #(set/subset? (set/intersection (mentioned-vars %) outer) own-vars)
        own-filters (filterv inside? conditions)
        joined-filters (vec (remove inside? conditions))]
    (when-not (substitution-safe? inner outer)
      (throw (UnsupportedOperationException.
              "RamaSail does not yet support EXISTS whose pattern uses an outer variable it does not bind first")))
    (when (or (partly-bound-join? args (mentioned-vars pattern))
              (partly-bound-join? [inner] (into #{} (mapcat mentioned-vars) conditions)))
      (throw (UnsupportedOperationException.
              "RamaSail leaves EXISTS on a variable that a joined pattern may leave unbound to RDF4J")))
    (when (rdf4j-ignores-outer? pattern conditions own-vars outer)
      (throw (UnsupportedOperationException.
              "RamaSail leaves EXISTS with sameTerm or = <iri> on an outer variable, or a one-row VALUES, to RDF4J")))
    (let [right (if (seq own-filters)
                  (compile-filter (tuple-expr->plan inner) [inner] own-filters)
                  (tuple-expr->plan inner))
          condition (when (seq joined-filters) (and-exprs (map value-expr->plan joined-filters)))
          shared (set/intersection outer (all-binding-names [inner]))
          join-vars (shared-assured-vars args inner)
          independent? (and (nil? condition) (empty? shared))]
      (with-keyed-right
        (semi-join-node sub-plan
                        ;; the same answer for every row: one solution decides it
                        (if independent? {:op :slice :sub-plan right :offset 0 :limit 1} right)
                        join-vars
                        condition
                        anti?)
        (and (nil? condition) (= (count shared) (count join-vars)))))))

(defn- compile-filter
  "Filter `sub-plan`, the plan of the join of `args`, by `condition`: a ValueExpr,
   or a vector of them that must all hold. The plain conditions run first."
  [sub-plan args condition]
  (let [conditions (if (vector? condition) condition (conjuncts condition))
        tests (keep exists-test conditions)
        plain (remove exists-test conditions)
        filtered (if (seq plain)
                   {:op :filter
                    :sub-plan sub-plan
                    :expr (if (or (seq tests) (vector? condition))
                            (and-exprs (map value-expr->plan plain))
                            (value-expr->plan condition))}
                   sub-plan)]
    (reduce #(compile-exists %1 args %2) filtered tests)))

(defmethod tuple-expr->plan Filter [^Filter f]
  (compile-filter (tuple-expr->plan (.getArg f)) [(.getArg f)] (.getCondition f)))

(defmethod tuple-expr->plan Difference [^Difference d]
  ;; MINUS removes a row only when it agrees with a solution of the right side
  ;; on at least one variable both bind. The right side sees no outer values.
  (let [left (.getLeftArg d)
        right (.getRightArg d)
        join-vars (shared-assured-vars [left] right)]
    (cond
      ;; RDF4J removes even a row without bindings, which shares no variable
      (empty? (assured-binding-names [left]))
      (throw (UnsupportedOperationException.
              "RamaSail leaves MINUS with nothing bound before it to RDF4J"))

      ;; nothing in common: MINUS removes nothing
      (empty? (set/intersection (all-binding-names [left]) (all-binding-names [right])))
      (tuple-expr->plan left)

      ;; every pair of rows has the join variables in common
      (seq join-vars)
      (semi-join-node (tuple-expr->plan left) (tuple-expr->plan right) join-vars nil true)

      :else
      (throw (UnsupportedOperationException.
              "RamaSail does not yet support MINUS whose shared variables may all be unbound")))))

(defmethod tuple-expr->plan Extension [^Extension ext]
  {:op :bind
   :sub-plan (tuple-expr->plan (.getArg ext))
   :bindings (vec (for [^ExtensionElem elem (.getElements ext)]
                    {:var (str "?" (.getName elem))
                     :expr (value-expr->plan (.getExpr elem))}))})

(defmethod tuple-expr->plan Order [^Order ord]
  {:op :order
   :sub-plan (tuple-expr->plan (.getArg ord))
   :order-specs (vec (for [^OrderElem elem (.getElements ord)]
                       {:expr (value-expr->plan (.getExpr elem))
                        :ascending (.isAscending elem)}))})

(defmethod tuple-expr->plan Group [^Group g]
  ;; GROUP BY with aggregates
  ;; Group bindings = the GROUP BY variables
  ;; Group elements = the aggregate expressions (COUNT, SUM, etc.)
  (let [group-vars (binding-names->vars (.getGroupBindingNames g))
        aggregates (vec (for [^GroupElem elem (.getGroupElements g)]
                          {:name (str "?" (.getName elem))
                           :agg (value-expr->plan (.getOperator elem))}))]
    {:op :group
     :sub-plan (tuple-expr->plan (.getArg g))
     :group-vars group-vars
     :aggregates aggregates}))

;;; -----------------------------------------------------------------------------
;;; Initial Binding Set Support
;;; -----------------------------------------------------------------------------

(defn- substitute-var
  "If var-str starts with '?' and that variable has a binding, return the bound value.
   Otherwise return the original var-str."
  [var-str bindings-map]
  (if (and (string? var-str) (str/starts-with? var-str "?"))
    (let [var-name (subs var-str 1)]  ;; Remove "?" prefix
      (if-let [bound-val (get bindings-map var-name)]
        bound-val
        var-str))
    var-str))

(defn- substitute-in-pattern
  "Substitute bound variables in a BGP pattern with their constant values."
  [pattern bindings-map]
  ;; assoc (not a fresh map) so pattern flags such as :named-graphs-only survive
  (assoc pattern
         :s (substitute-var (:s pattern) bindings-map)
         :p (substitute-var (:p pattern) bindings-map)
         :o (substitute-var (:o pattern) bindings-map)
         :c (substitute-var (:c pattern) bindings-map)))

(defn- substitute-in-expr
  "Substitute bound variables in a value expression."
  [expr bindings-map]
  (case (:type expr)
    :var (let [var-name (:name expr)
               var-key (if (str/starts-with? var-name "?")
                         (subs var-name 1)
                         var-name)]
           (if-let [bound-val (get bindings-map var-key)]
             {:type :const :val bound-val}
             expr))
    :const expr
    :cmp (assoc expr
                :left (substitute-in-expr (:left expr) bindings-map)
                :right (substitute-in-expr (:right expr) bindings-map))
    :logic (if (= :not (:op expr))
             (assoc expr :arg (substitute-in-expr (:arg expr) bindings-map))
             (assoc expr
                    :left (substitute-in-expr (:left expr) bindings-map)
                    :right (substitute-in-expr (:right expr) bindings-map)))
    :math (assoc expr
                 :left (substitute-in-expr (:left expr) bindings-map)
                 :right (substitute-in-expr (:right expr) bindings-map))
    :str (assoc expr :arg (substitute-in-expr (:arg expr) bindings-map))
    :coalesce (assoc expr :args (mapv #(substitute-in-expr % bindings-map) (:args expr)))
    :bound (if (contains? bindings-map (subs (:var expr) 1))
             {:type :const :val (val->str BooleanLiteral/TRUE)}
             expr)
    (:agg :is-triple :triple-subject :triple-predicate :triple-object)
    (cond-> expr (:arg expr) (assoc :arg (substitute-in-expr (:arg expr) bindings-map)))
    :if (assoc expr
               :condition (substitute-in-expr (:condition expr) bindings-map)
               :then (substitute-in-expr (:then expr) bindings-map)
               :else (substitute-in-expr (:else expr) bindings-map))
    (:type-check :lang :datatype) (assoc expr :arg (substitute-in-expr (:arg expr) bindings-map))
    :langmatches (assoc expr
                        :left (substitute-in-expr (:left expr) bindings-map)
                        :right (substitute-in-expr (:right expr) bindings-map))
    :regex (cond-> (assoc expr
                          :arg (substitute-in-expr (:arg expr) bindings-map)
                          :pattern (substitute-in-expr (:pattern expr) bindings-map))
             (:flags expr) (assoc :flags (substitute-in-expr (:flags expr) bindings-map)))
    :in (assoc expr
               :arg (substitute-in-expr (:arg expr) bindings-map)
               :set (mapv #(substitute-in-expr % bindings-map) (:set expr)))
    :same-term (assoc expr
                      :left (substitute-in-expr (:left expr) bindings-map)
                      :right (substitute-in-expr (:right expr) bindings-map))
    :triple-constructor (assoc expr
                               :subject (substitute-in-expr (:subject expr) bindings-map)
                               :predicate (substitute-in-expr (:predicate expr) bindings-map)
                               :object (substitute-in-expr (:object expr) bindings-map))
    expr))

(declare substitute-in-plan)

(defn- remove-substituted-vars
  "Remove variables from join-vars that have been substituted with constants.
   Variables are stored with '?' prefix (e.g., '?Y'), bindings-map keys are without (e.g., 'Y')."
  [join-vars bindings-map]
  (vec (remove (fn [var-name]
                 ;; var-name is like "?Y", bindings-map keys are like "Y"
                 (let [key (if (str/starts-with? var-name "?")
                             (subs var-name 1)
                             var-name)]
                   (contains? bindings-map key)))
               join-vars)))

(defn- rebind-substituted
  "`substituted` (`plan` after substitution) binding `vars` again where `plan`
   bound them in every row: its patterns now hold constants, but its rows must
   still have the variables. COALESCE, since VALUES is not substituted and may
   hold another value."
  [substituted plan vars bindings-map]
  (let [always (always-bound-vars plan)
        bindings (into [] (for [v vars
                                :let [value (get bindings-map (subs v 1))]
                                :when (and value (contains? always v))]
                            {:var v :expr {:type :coalesce :args [{:type :var :name v}
                                                                  {:type :const :val value}]}}))]
    (if (seq bindings)
      {:op :bind :sub-plan substituted :bindings bindings}
      substituted)))

(declare substitute-in-plan)

(defn- values-vars
  "The variables of the VALUES tables in `plan`."
  [plan]
  (into #{} (mapcat :vars) (filter #(= :values (:op %)) (tree-seq coll? seq plan))))

(defn- keyed-right
  "The right side of a semi-join for the values of one left row's `join-vars`:
   {:placeholders {var constant} :plan p :one? bool}, where p holds the placeholders
   as constants. This is how RDF4J evaluates EXISTS; the executor prefers it
   when there are few different keys (see semi-join-right-plan in
   query/helpers). With `one?` the first match ends the search, unless a VALUES
   table, which is not substituted, may still disagree with the key."
  [right join-vars one?]
  (let [placeholders (into {} (map (fn [v] [v (str "<urn:x-rama-sail:key:" (subs v 1) ">")])) join-vars)
        bindings-map (update-keys placeholders #(subs % 1))
        plan (rebind-substituted (substitute-in-plan right bindings-map) right join-vars bindings-map)]
    {:placeholders placeholders
     :plan (if (and one? (empty? (values-vars right)))
             {:op :slice :sub-plan plan :offset 0 :limit 1}
             plan)
     :one? one?}))

(defn- substitute-in-plan
  "Recursively substitute bound variables with constant values throughout a plan."
  [plan bindings-map]
  (case (:op plan)
    :bgp (assoc plan :pattern (substitute-in-pattern (:pattern plan) bindings-map))
    :values plan  ;; left as it is, like RDF4J does
    :join (assoc plan
                 :left (substitute-in-plan (:left plan) bindings-map)
                 :right (substitute-in-plan (:right plan) bindings-map)
                 :join-vars (remove-substituted-vars (:join-vars plan) bindings-map))
    :left-join (cond-> (assoc plan
                              :left (substitute-in-plan (:left plan) bindings-map)
                              ;; variables only a matched OPTIONAL binds
                              :right (rebind-substituted
                                      (substitute-in-plan (:right plan) bindings-map)
                                      (:right plan)
                                      (set/difference (always-bound-vars (:right plan)) (always-bound-vars (:left plan)))
                                      bindings-map)
                              :join-vars (remove-substituted-vars (:join-vars plan) bindings-map))
                 (:condition plan) (assoc :condition (substitute-in-expr (:condition plan) bindings-map)))
    :semi-join (let [left (substitute-in-plan (:left plan) bindings-map)
                     right (substitute-in-plan (:right plan) bindings-map)
                     ;; a VALUES table on the right may still bind a variable whose
                     ;; value the left rows no longer hold: compare it here
                     unchecked (for [v (-> (always-bound-vars (:left plan))
                                           (set/intersection (values-vars right) (get-plan-vars right))
                                           (set/difference (get-plan-vars left)))
                                     :let [value (get bindings-map (subs v 1))]
                                     :when value
                                     :let [constant {:type :const :val value}]]
                                 {:type :same-term
                                  :left {:type :coalesce :args [{:type :var :name v} constant]}
                                  :right constant})]
                 (cond-> (assoc plan
                                :left left
                                :right (if (seq unchecked)
                                         {:op :filter :sub-plan right :expr (and-exprs unchecked)}
                                         right)
                                :join-vars (remove-substituted-vars (:join-vars plan) bindings-map))
                   (:condition plan) (assoc :condition (substitute-in-expr (:condition plan) bindings-map))
                   (:keyed plan) (with-keyed-right (:one? (:keyed plan)))))
    :union (let [both (always-bound-vars plan)
                 ;; variables only this branch binds
                 branch #(rebind-substituted (substitute-in-plan % bindings-map) %
                                             (set/difference (always-bound-vars %) both) bindings-map)]
             (assoc plan :left (branch (:left plan)) :right (branch (:right plan))))
    :filter (assoc plan
                   :sub-plan (substitute-in-plan (:sub-plan plan) bindings-map)
                   :expr (substitute-in-expr (:expr plan) bindings-map))
    :project (assoc plan :sub-plan (rebind-substituted (substitute-in-plan (:sub-plan plan) bindings-map)
                                                       (:sub-plan plan) (:vars plan) bindings-map))
    :distinct (assoc plan :sub-plan (substitute-in-plan (:sub-plan plan) bindings-map))
    :slice (assoc plan :sub-plan (substitute-in-plan (:sub-plan plan) bindings-map))
    :order (assoc plan
                  :sub-plan (substitute-in-plan (:sub-plan plan) bindings-map)
                  :order-specs (mapv #(update % :expr substitute-in-expr bindings-map) (:order-specs plan)))
    :bind (assoc plan
                 :sub-plan (substitute-in-plan (:sub-plan plan) bindings-map)
                 :bindings (mapv #(update % :expr substitute-in-expr bindings-map) (:bindings plan)))
    :group (assoc plan
                  :sub-plan (substitute-in-plan (:sub-plan plan) bindings-map)
                  :aggregates (mapv #(update % :agg substitute-in-expr bindings-map) (:aggregates plan)))
    :ask (assoc plan :sub-plan (substitute-in-plan (:sub-plan plan) bindings-map))
    :self-join (assoc plan
                      :predicate (substitute-var (:predicate plan) bindings-map)
                      :join-var (substitute-var (:join-var plan) bindings-map)
                      :left-subject (substitute-var (:left-subject plan) bindings-map)
                      :right-subject (substitute-var (:right-subject plan) bindings-map)
                      :context (substitute-var (:context plan) bindings-map))
    :type-lookup (assoc plan
                        :subject-var (substitute-var (:subject-var plan) bindings-map)
                        :type-iri (substitute-var (:type-iri plan) bindings-map)
                        :context (substitute-var (:context plan) bindings-map))
    :batch-enrich (assoc plan
                         :sub-plan (substitute-in-plan (:sub-plan plan) bindings-map)
                         :predicate (substitute-var (:predicate plan) bindings-map)
                         :subject-var (substitute-var (:subject-var plan) bindings-map)
                         :object-var (substitute-var (:object-var plan) bindings-map)
                         :context (substitute-var (:context plan) bindings-map))
    (:singleton :empty) plan
    :zero-length-path (assoc plan
                             :subject (substitute-var (:subject plan) bindings-map)
                             :object (substitute-var (:object plan) bindings-map))
    :arbitrary-length-path (assoc plan
                                  :subject (substitute-var (:subject plan) bindings-map)
                                  :object (substitute-var (:object plan) bindings-map)
                                  :step-plan (substitute-in-plan (:step-plan plan) bindings-map))
    plan))

(defn apply-initial-bindings
  "Substitute bound variables in a plan with their constant values.
   Used when evaluateInternal receives initial bindings that should constrain results.
   This transforms the plan so that variables with bindings become constants in BGP patterns."
  [plan ^BindingSet bindings]
  (let [bindings-map (into {}
                           (for [name (.getBindingNames bindings)
                                 :let [value (.getValue bindings name)]
                                 :when value]
                             [name (val->str value)]))]
    (if (empty? bindings-map)
      plan
      (substitute-in-plan plan bindings-map))))

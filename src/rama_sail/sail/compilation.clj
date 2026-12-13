(ns ^:no-doc rama-sail.sail.compilation
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [rama-sail.sail.serialization :refer [val->str]]
            [rama-sail.sail.optimization :refer [is-variable? estimate-plan-cardinality always-bound-vars]])
  (:import [org.eclipse.rdf4j.query.algebra And ArbitraryLengthPath BindingSetAssignment Compare Compare$CompareOp Distinct EmptySet Reduced Filter LeftJoin Not Or TupleExpr StatementPattern Join Projection SingletonSet Union ValueConstant ValueExpr Var QueryRoot Slice ZeroLengthPath
            Extension ExtensionElem MathExpr MathExpr$MathOp Str Coalesce Bound FunctionCall
            Order OrderElem
            Group GroupElem Count Sum Avg Min Max
            If Regex In ListMemberOperator IsURI IsBNode IsLiteral IsNumeric Lang LangMatches Datatype SameTerm
            TripleRef ValueExprTripleRef StatementPattern$Scope
            IsTriple TripleComponent TripleComponent$Role]
           [org.eclipse.rdf4j.query BindingSet]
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

;; Forward declaration for value-expr->plan (used by LeftJoin for condition)
(declare value-expr->plan)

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
      {:op :filter
       :sub-plan (compile-join (if lf (.getArg f) left) (if rf (.getArg f) right))
       :expr (value-expr->plan (.getCondition f))}
      (compile-join left right))))

(defmethod tuple-expr->plan LeftJoin [^LeftJoin j]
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

(defmethod tuple-expr->plan Filter [^Filter f]
  {:op :filter
   :sub-plan (tuple-expr->plan (.getArg f))
   :expr (value-expr->plan (.getCondition f))})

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

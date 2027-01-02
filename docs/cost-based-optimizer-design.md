# SirixDB Cost-Based Query Optimizer

## Design Document, Code Tour & Educational Guide

---

## Table of Contents

1. [What Is a Cost-Based Optimizer and Why Do We Need One?](#1-what-is-a-cost-based-optimizer-and-why-do-we-need-one)
2. [Architecture Overview](#2-architecture-overview)
3. [The Cost-Based Pipeline](#3-the-cost-based-pipeline)
4. [JQGM Rewrite Rules (Logical Optimization)](#4-jqgm-rewrite-rules-logical-optimization)
5. [Cost-Based Analysis](#5-cost-based-analysis)
6. [Join Reordering](#6-join-reordering)
7. [Mesh Population & Selection](#7-mesh-population--selection)
8. [Index Decomposition (Rules 5-6)](#8-index-decomposition-rules-5-6)
9. [Cost-Driven Routing](#9-cost-driven-routing)
10. [Vectorized Execution (Not in the Pipeline)](#10-vectorized-execution-not-in-the-pipeline)
11. [Index Matching (Physical Rewrite)](#11-index-matching-physical-rewrite)
12. [Statistics Infrastructure](#12-statistics-infrastructure)
13. [Adaptive Re-Optimization](#13-adaptive-re-optimization)
14. [Plan Cache](#14-plan-cache)
15. [EXPLAIN Function & QueryPlan API](#15-explain-function--queryplan-api)
16. [Runtime Integration](#16-runtime-integration)
17. [Testing Strategy](#17-testing-strategy)
18. [Glossary](#18-glossary)
19. [References](#19-references)
20. [Code Tour: File Map](#20-code-tour-file-map)

---

## 1. What Is a Cost-Based Optimizer and Why Do We Need One?

### The Problem

Consider this query over a JSON document with 10 million product records:

```xquery
for $product in jn:doc('shop','products')[]
where $product.price > 9990
return $product.name
```

Without an optimizer, the database would:
1. Scan **all 10 million records** sequentially
2. Check each record's `price` field
3. Return the ~10 records that match

With a CAS (Content And Structure) index on `price`, the database could instead:
1. Look up `price > 9990` in the index directly
2. Read only the ~10 matching records

The first approach reads 10 million records. The second reads ~10. But the optimizer must **decide which approach is cheaper**, because indexes aren't always faster — for a query like `where $product.price > 0` that matches *everything*, the index lookup adds overhead without filtering anything out.

### What a Cost-Based Optimizer Does

A cost-based optimizer is a compiler component that:

1. **Considers multiple execution strategies** ("plans") for the same query
2. **Estimates the cost** of each plan using statistics about the data (how many records exist, how values are distributed, what indexes are available)
3. **Picks the cheapest plan**

This is exactly what happens when you use a GPS navigator: it considers multiple routes, estimates travel time for each (using traffic data = statistics), and picks the fastest one. A "rule-based" optimizer would be like always taking highways — usually good, but not when the highway is congested.

### How This Fits Into SirixDB

SirixDB is a **bitemporal database**: it stores every revision of your data immutably. This creates unique optimization challenges:

- **Time-travel queries** (`jn:doc('db','res',5)`) target a specific historical revision. The data distribution at revision 5 may be completely different from revision 50.
- **Immutable revisions** allow statistics reuse across commits; see the StatisticsCatalog section for histogram lifetime.
- **Multiple index types** (CAS, PATH, NAME) serve different query patterns, and the optimizer must pick the right one — or decide that no index helps.

### Implementation References

- Stage registration is owned by `SirixOptimizer` (see Section 3)
- Based on academic research from TU Kaiserslautern, VLDB, and SIGMOD

---

## 2. Architecture Overview

### The Big Picture

When you execute a query in SirixDB, it goes through three phases:

```
  ┌─────────────────────────────────────────────────────────────┐
  │                     Query Compilation                       │
  │                                                             │
  │   Query String ──► Parser ──► AST ──► Optimizer ──► AST'   │
  │                              (tree)    (stages)    (better  │
  │                                                     tree)   │
  └─────────────────────────────────┬───────────────────────────┘
                                    │
  ┌─────────────────────────────────▼───────────────────────────┐
  │                      Translation                            │
  │                                                             │
  │   AST' ──► SirixTranslator ──► Physical Operators           │
  │            (reads annotations)  (TableJoin, IndexExpr, etc) │
  └─────────────────────────────────┬───────────────────────────┘
                                    │
  ┌─────────────────────────────────▼───────────────────────────┐
  │                       Execution                             │
  │                                                             │
  │   Physical Operators ──► Cursor iteration ──► Results       │
  └─────────────────────────────────────────────────────────────┘
```

**Key insight**: The optimizer doesn't produce a separate "plan" data structure. Instead, it **annotates the existing AST** (Abstract Syntax Tree) with properties like "use index #7" or "estimated cardinality: 150". The translator reads these annotations when building physical operators. This keeps the optimizer non-invasive — the AST is the plan.

### What Is an AST?

An AST (Abstract Syntax Tree) is a tree representation of a parsed query. For example:

```xquery
for $x in jn:doc('db','res')[] where $x.price > 50 return $x.name
```

Becomes roughly:

```
FlowrExpr
├── ForBind
│   ├── Variable: $x
│   └── FunctionCall: jn:doc('db','res')
│       └── ArrayAccess: []
├── Selection (where)
│   └── ComparisonExpr: $x.price > 50
└── Return
    └── DerefExpr: $x.name
```

Each node in this tree is a Brackit `AST` object. The optimizer walks this tree, analyzes it, and annotates nodes with optimization decisions stored as key-value properties.

### Entry Points

**`SirixCompileChain`** (`SirixCompileChain.java`) is the entry point. It extends Brackit's `CompileChain` and plugs in:
- `SirixOptimizer` (our cost-based optimizer) via `getOptimizer()`
- `SirixTranslator` (our custom translator) via `getTranslator()`

```java
// How a query gets compiled and executed:
try (var chain = SirixCompileChain.createWithJsonStore(store);
     var ctx = SirixQueryContext.createWithJsonStore(store)) {
    new Query(chain, "for $x in jn:doc('db','res')[] return $x").serialize(ctx, writer);
}
```

### AST Properties — The Communication Channel

Optimization decisions flow between stages via **AST properties**. These are string-keyed values attached to AST nodes. Cost-based property keys are defined as constants in `CostProperties.java` to prevent typos; other stages own their annotation keys:

```java
// CostProperties.java — centralized property key constants
public static final String PREFER_INDEX = "costBased.preferIndex";       // Boolean
public static final String INDEX_SCAN_COST = "costBased.indexScanCost";  // Double
public static final String ESTIMATED_CARDINALITY = "costBased.estimatedCardinality"; // Long
// ... other cost-based property keys
```

This is analogous to how HTTP headers carry metadata alongside the request body — the AST carries the query structure, and properties carry optimization metadata alongside it.

| Category | Example Keys | Set By | Read By |
|----------|-------------|--------|---------|
| Cost hints | `PREFER_INDEX`, `INDEX_SCAN_COST`, `SEQ_SCAN_COST` | CostBasedStage | MeshPopulation, CostDrivenRouting |
| Cardinality | `ESTIMATED_CARDINALITY`, `PATH_CARDINALITY` | CardinalityEstimator | JoinReorder, MeshPopulation |
| Join metadata | `JOIN_COST`, `JOIN_LEFT_CARD`, `JOIN_SWAPPED` | JoinReorderStage | MeshPopulation, MeshSelection |
| Fusion | `JOIN_FUSED`, `FUSED_OPERATOR` | JqgmRewriteStage | CostBasedJoinReorder |
| Decomposition | `DECOMPOSITION_TYPE`, `INTERSECTION_JOIN` | IndexDecompositionStage | SirixPipelineStrategy |
| Mesh | `MESH_CLASS_ID` | MeshPopulationStage | MeshSelectionStage |
| Routing | `INDEX_GATE_CLOSED` | CostDrivenRoutingStage | [The Cost Gate Check](#the-cost-gate-check) |

---

## 3. The Cost-Based Pipeline

The optimizer is a **pipeline** of stages. Each stage implements the `Stage` interface with a single method: `AST rewrite(StaticContext sctx, AST ast)`. The stages run sequentially, each receiving the AST from the previous stage and returning a (possibly modified) AST.

**`SirixOptimizer`** (`SirixOptimizer.java`) assembles and runs the pipeline. It extends Brackit's
`TopDownOptimizer`: the stages of the query library come first, Sirix puts two of its own among them and
appends the rest. The sections below explain the stages of the cost-based part, and name a stage by its
class; its position is in the inventory and nowhere else.

### Stage Inventory

These are the stages of a default `SirixOptimizer`, in the order in which they run.
`OptimizerStageInventoryTest` compares the table with the pipeline that is really built
([CONV-108](../spec/CONV-conventions.md#conv-108--the-documented-optimizer-pipeline-is-the-one-that-is-built)):
who adds, removes, renames or moves a stage changes the table in the same pull request.

| # | Stage | From | Join budget can skip it | What it does |
|---|---|---|---|---|
| 1 | `HashMembershipStage` | Sirix | no | Marks a single-equality semi-join or anti-join for a hash membership test, before Brackit turns the nested FLWOR into a per-row join |
| 2 | `Simplification` | Brackit | no | Folds constants and merges path steps |
| 3 | `Pipelining` | Brackit | no | Turns FLWOR expressions into top-down operator pipelines |
| 4 | `Reordering` | Brackit | no | Splits conjunctions and pulls selections up |
| 5 | `JoinKeyPreferenceStage` | Sirix | no | Puts an equality first in the selection chain, so that the join gets a hash key |
| 6 | `JoinRecognition` | Brackit | no | Rewrites loops with a comparison between them to joins |
| 7 | `Unnest` | Brackit | no | Unnests `let`-bound subqueries through left joins |
| 8 | `FinalizePipeline` | Brackit | no | Merges the remaining predicates, removes trivial left joins and prepares grouping aggregates |
| 9 | `VectorizedGroupByDetection` | Brackit | no | Annotates the shapes that a registered `VectorizedExecutor` can run |
| 10 | `Finalize` | Brackit | no | Removes needless sorting and deduplication of path results |
| 11 | `AstDumpStage` | Sirix | no | Prints the tree with `-Dsirix.debug.ast=true`; does nothing otherwise |
| 12 | `ArrayCountToSizeStage` | Sirix | no | Rewrites `count(E[])` to the stored size of the array |
| 13 | `JqgmRewriteStage` | Sirix | no | Reorganizes the query logically: annotates predicates and fuses joins ([section 4](#4-jqgm-rewrite-rules-logical-optimization)) |
| 14 | `CostBasedStage` | Sirix | no | Estimates cardinalities and costs, and decides whether an index helps ([section 5](#5-cost-based-analysis)) |
| 15 | `JoinReorderStage` | Sirix | yes | Finds the cheapest order of the joins ([section 6](#6-join-reordering)) |
| 16 | `MeshPopulationStage` | Sirix | yes | Records the alternative plans ([section 7](#7-mesh-population--selection)) |
| 17 | `MeshSelectionStage` | Sirix | yes | Applies the cheapest alternative of each set ([section 7](#7-mesh-population--selection)) |
| 18 | `IndexDecompositionStage` | Sirix | no | Restructures joins at index boundaries ([section 8](#8-index-decomposition-rules-5-6)) |
| 19 | `CostDrivenRoutingStage` | Sirix | no | Closes the index gate where a scan is cheaper ([section 9](#9-cost-driven-routing)) |
| 20 | `SirixOptimizer lambda` | Sirix | no | Runs the walker `JsonValidTimeStep`, which folds valid-time predicates into an index access |
| 21 | `IndexRoutedSourceStage` | Sirix | no | Admits a loop over `jn:open-bitemporal` as a projection scan with a row mask |
| 22 | `GroupAggregateDetectionStage` | Sirix | no | Detects grouped aggregates that a projection can answer |
| 23 | `CorrelatedGroupAggregateDetectionStage` | Sirix | no | Detects grouped aggregates whose source depends on an outer loop |
| 24 | `JoinedGroupAggregateDetectionStage` | Sirix | no | Detects grouped aggregates over an equality join of columns |
| 25 | `RowMaterializeDetectionStage` | Sirix | no | Detects record constructors whose fields a projection covers |
| 26 | `SortedScanDetectionStage` | Sirix | no | Detects ordered scans over projected fields |
| 27 | `ComputedAggregateDetectionStage` | Sirix | no | Detects aggregates over arithmetic on projected fields |
| 28 | `IndexMatching` | Sirix | no | Rewrites the tree to use CAS, PATH and NAME indexes ([section 11](#11-index-matching-physical-rewrite)) |
| 29 | `CheapFirstConjunctStage` | Sirix | no | Puts the cheap conjuncts of the remaining predicates first |
| 30 | `XmlProjectionStage` | Sirix | no | Plans loops and paths over XML records that a projection can answer ([QRY-912](../spec/QRY-query-execution.md#qry-912--xml-queries-answered-from-a-projection-index)) |
| 31 | `LetMaterializationStage` | Sirix | no | Marks pure `let` initializers that are used repeatedly, to be computed once per tuple |

The join budget is `sirix.optimizer.maxJoinRelations`, default 12; see
[Deterministic Work Budgets](#deterministic-work-budgets). Some stages are only installed while a
switch is on, which is the default: `JoinRecognition` and `JoinKeyPreferenceStage` (Brackit's join
detection, and `sirix.optimizer.joinKeyPreference` for the second), `Unnest` (Brackit's unnesting) and
`CheapFirstConjunctStage`. `VectorizedDetectionStage` and `VectorizedRoutingStage` exist as classes but
are not installed ([section 10](#10-vectorized-execution-not-in-the-pipeline)).

### Sirix Stages Among Brackit's

`JoinKeyPreferenceStage` is not appended after Brackit's stages like the cost-based stages;
it is inserted into Brackit's own stage list directly before its `JoinRecognition`, because it has to order the
selection chain below a binding *before* Brackit picks the join condition. The join is then keyed on
an eligible equality — a hash join — instead of on whichever comparison happens to head that chain,
and the predicates that reference no earlier binding filter the join's build side. It is installed
only when Brackit's join detection is on and `-Dsirix.optimizer.joinKeyPreference` is not `false`;
a missing `JoinRecognition` anchor fails optimizer construction rather than silently dropping the
stage. The javadoc of `JoinKeyPreferenceWalker` owns which equalities qualify, which predicates move
where, and how the move changes which rows a predicate sees.

`SirixOptimizer` also prepends `HashMembershipStage`, which marks single-equality semi/anti-join
selections before Brackit's join rewriting turns the nested FLWOR into a per-row join.
`SirixPipelineStrategy` compiles those selections to a physical `HashMembershipJoin`; each cursor
owns its membership table and inner iterator.
[QUERY_MEMBERSHIP_OPTIMIZATION.md](QUERY_MEMBERSHIP_OPTIMIZATION.md) owns that rule, its admission
conditions, its work bounds and its disable property.

### Final Residual Predicate Ordering

`CheapFirstConjunctStage` runs after index matching, before `LetMaterializationStage`.
[performance/cheap-first/README.md](performance/cheap-first/README.md) owns its admission rules,
disable property, regression coverage and measurement protocol.
The subsequent stage is described in the
[let-bound FLWOR reference](LET_MATERIALIZATION_VERIFICATION.md).

### Why This Order?

The ordering is deliberate:
- **Logical rewrites first** (`JqgmRewriteStage`): Simplify the query before analyzing costs, so the cost model sees a cleaner structure.
- **Cost analysis before join reordering** (`CostBasedStage`, `JoinReorderStage`): The join reorderer needs cardinality estimates to compare join orders. Those estimates come from `CostBasedStage`.
- **Mesh before decomposition** (`MeshPopulationStage`, `MeshSelectionStage`, `IndexDecompositionStage`): The Mesh records the alternative plans. Decomposition happens after the best alternative is selected, so it only restructures the chosen plan.
- **Routing before index matching** (`CostDrivenRoutingStage`, `IndexMatching`): The routing stage supplies `INDEX_GATE_CLOSED`; [The Cost Gate Check](#the-cost-gate-check) describes its consumers.
- **Valid-time folding before the detection stages** (the lambda, then `IndexRoutedSourceStage`): the source path that `IndexRoutedSourceStage` supplies is what `GroupAggregateDetectionStage` requires.
- **Detection of covered plans before index matching**: a plan that a projection answers alone is recognized before `IndexMatching` replaces its source.

### Deterministic Work Budgets

The optimizer sheds the exploratory join and mesh stages according to the shape of the query, not the
time that has passed. When the tree holds more `ForBind` and `Join` nodes than
`sirix.optimizer.maxJoinRelations` allows (default 12), it skips every stage that implements
`BudgetSheddable`: `JoinReorderStage`, `MeshPopulationStage` and `MeshSelectionStage`. It counts once,
when it reaches the first of them, because `JqgmRewriteStage` and Brackit's join recognition have formed
the joins by then. All other stages always run. Skipping can therefore change the order of the joins, never
the result and never which index a query uses, and the same query gets the same plan on every machine.

The budget replaced a limit of 50 ms on the clock, which could drop a stage on a slow machine. It does
not limit the time of a whole compilation. The javadoc of `MAX_JOIN_RELATIONS_FOR_REORDER` in
`SirixOptimizer` derives the default. `BindingDependencies` separately bounds each residual term's
dependency proof.

---

## 4. JQGM Rewrite Rules (Logical Optimization)

### What Are Logical Rewrites?

Logical rewrites transform a query into an **equivalent but more efficient form** without considering physical execution details (indexes, I/O costs, etc.). Think of it like algebraic simplification: `2x + 3x = 5x` is the same math, just simpler.

**`JqgmRewriteStage`** (`JqgmRewriteStage.java`) applies three rewrite "walkers" (tree visitors) based on the JQGM model from Weiner et al.:

### Rule 1: Join Fusion (`JoinFusionWalker.java`)

**Problem**: The parser may produce a chain of binary (two-input) joins: `A JOIN B`, then the result `JOIN C`. But the join reorderer (`JoinReorderStage`) needs to see all three relations at once to find the optimal order.

**Solution**: Walk the AST looking for adjacent joins that share variables. Annotate them with a shared `JOIN_FUSION_GROUP_ID` so `JoinReorderStage` treats them as one n-way join.

**Example**:
```
Before: Join(Join(A, B), C)   -- two separate binary joins
After:  Join(A, B, C)         -- fused: reorderer can consider all 3! = 6 orderings
```

### Rule 2: Select-Join Fusion (`SelectJoinFusionWalker.java`)

**Problem**: A WHERE predicate sitting above a join could be pushed into the join condition, filtering rows earlier and reducing intermediate result sizes.

**Solution**: Identify predicates that reference variables from both sides of a join. Annotate them with `JOIN_PREDICATE_PUSHED=true` so downstream stages know the predicate can be evaluated during the join, not after.

**Analogy**: Instead of inviting 1000 people to a party and then checking IDs at the door, check IDs before they enter the bus (push the filter earlier in the pipeline).

### Rule 3: Select-Access Fusion (`SelectAccessFusionWalker.java`)

**Problem**: Predicate metadata must be available to cost analysis alongside the field access.

**Solution**: `SelectAccessFusionWalker` annotates the filter and its access child with predicate metadata (`FUSED_OPERATOR`, `FUSED_FIELD_NAME`) for cost analysis. The automatic CAS routing contract is owned by [Runtime revision routing for CAS lookups](RUNTIME_REVISION_CAS.md).

---

## 5. Cost-Based Analysis

### What Happens Here

This is the **core** of the optimizer. `CostBasedStage` (`CostBasedStage.java`) answers the fundamental question: **for each data access in the query, is it cheaper to scan all records or use an index?**

For each ForBind/LetBind node (which represents a loop over data), it:

1. **Extracts the JSON path** from the `jn:doc('db','res')[]...` expression
2. **Looks up statistics** — how many records match this path? What's the value distribution?
3. **Checks for indexes** — is there a CAS/PATH/NAME index that covers this path?
4. **Estimates selectivity** — what fraction of records does the WHERE predicate filter out?
5. **Calculates costs** — sequential scan cost vs. index scan cost
6. **Annotates the AST** with the decision

### The Cost Model (`JsonCostModel.java`)

The cost model assigns a **numeric cost** to each physical operation. Costs are unitless — they only need to be **comparable** to each other (like comparing GPS route times).

The model captures SirixDB's specific storage architecture:

**Sequential scan** — reading the entire document:
```
cost = pages × IO_COST_PER_PAGE + tuples × CPU_COST_PER_TUPLE
     = (totalNodes / 1024) × 1.0 + totalNodes × 0.01
```
This models the benefit of sequential page access over random fetches. Its locality assumption
depends on the stored layout; see the [record-key contract](PROJECTION_INDEX_DEEP_DIVE.md#15-glossary)
before using key order as a proxy for document order.

**Index scan** — looking up records via a HOT (Height Optimized Trie) index:
```
cost = SETUP + TRAVERSAL_IO + DATA_IO + CPU
     = 3.0 + log16(pathCard) × 0.2 × 4.0 + ceil(pathCard/512) × 4.0 + pathCard × 0.01
```
Why the 3.0 setup cost? Opening an index requires reading the root page and initializing the iterator. Why `log16`? HOT tries have a fanout of ~16 (each internal node has ~16 children), so the tree height is `log16(n)`. The `0.2` factor means only 20% of trie levels cause actual I/O — upper levels are typically cached in the buffer pool.

**When does the index win?** For a 10-million-row document where only 10 rows match:
- Sequential scan: `10000 × 1.0 + 10M × 0.01 = 110,000`
- Index scan: `3.0 + 5.2 × 0.8 + 0.02 × 4.0 + 10 × 0.01 = 7.34`

The index is 15,000x cheaper. But for a query matching 90% of rows:
- Sequential scan: same 110,000
- Index scan: `3.0 + 5.2 × 0.8 + 17578 × 4.0 + 9M × 0.01 = 160,319`

Here the sequential scan wins because the index reads almost as many pages but adds traversal overhead.

### Selectivity Estimation (`SelectivityEstimator.java`)

**Selectivity** is the fraction of rows that pass a predicate. If `price > 50` matches 30% of products, the selectivity is 0.30. This is crucial because it determines how many rows an index scan actually reads.

**Default estimates** (when no histogram exists):
| Predicate | Default Selectivity | Reasoning |
|-----------|-------------------|-----------|
| `x = 42` | 1% (0.01) | Equality is usually very selective |
| `x > 50` | 33% (0.33) | Range typically selects a third |
| `x LIKE '%foo%'` | 25% (0.25) | Pattern match is moderately selective |
| Unknown | 50% (0.5) | Conservative default |

**With histograms** (data-driven estimates):
When a histogram is available for the field, the estimator uses the actual value distribution instead of defaults. For example, if a histogram shows that 90% of prices are between 0-100 and `price > 9990` matches only 0.1% of data, the selectivity is 0.001 — much more accurate than the default 33%.

**Compound predicates** — the tricky part:
- **AND**: `price > 50 AND category = 'books'` — are these independent? Naive multiplication (0.33 × 0.01 = 0.0033) often **underestimates** because predicates may be correlated (expensive products are often in specific categories). We use **SQL Server's exponential backoff**: sort selectivities ascending, then `s[0] × s[1]^(1/2) × s[2]^(1/3) × ...`. This dampens the effect of additional predicates.
- **OR**: `price < 10 OR price > 9990` — uses **inclusion-exclusion**: `P(A∪B) = P(A) + P(B) - P(A)×P(B)`. This prevents overestimation from naive addition.

### Cardinality Estimation (`CardinalityEstimator.java`)

**Cardinality** = the number of rows a pipeline stage produces. The estimator walks the FLWOR expression tree and calculates how many rows each node outputs:

| FLWOR Node | Formula | Intuition |
|------------|---------|-----------|
| ForBind | `inputCard × bindingCard` | Each input row generates `bindingCard` rows from the binding expression |
| LetBind | `inputCard` | Let bindings don't change the number of rows |
| Selection (WHERE) | `inputCard × selectivity` | The predicate filters out rows |
| GroupBy | `distinctCount` or `inputCard / 100` | Grouping reduces rows to the number of distinct groups |
| OrderBy | `inputCard` | Sorting doesn't change the count |
| Join | `leftCard × rightCard × 0.1` | Default assumption: 10% of cross-product rows match |

These estimates feed into join reordering (`JoinReorderStage`), where the optimizer needs to know how many rows each side of a join produces to pick the cheapest join order.

---

## 6. Join Reordering

### Why Join Order Matters

Consider joining three tables A (1000 rows), B (10 rows), C (100 rows):

- **Order A-B-C**: Join A×B = 1000×10 comparisons, then result×C = 100×100 comparisons. Total: 20,000.
- **Order B-A-C**: Join B×A = 10×1000 comparisons, then result×C = 100×100 comparisons. Total: 20,000.
- **Order B-C-A**: Join B×C = 10×100 comparisons, then result×A = 10×1000 comparisons. Total: 11,000.

The third order is almost 2x cheaper! With 10 tables, there are 10! = 3.6 million possible orderings. Brute-force enumeration is impossible for large joins.

### The DPhyp Algorithm (`AdaptiveJoinOrderOptimizer.java`)

We use **DPhyp** (Dynamic Programming via Hypergraph Partitioning), the same algorithm used in HyPer and Umbra — two of the fastest analytical databases in existence.

**How it works** (simplified):

1. Represent the join as a **graph**: each table is a node, each join condition is an edge.
2. Use **dynamic programming** to find the cheapest way to join subsets of tables.
3. The key insight: you don't need to enumerate all orderings. DPhyp only considers **connected subgraph complement pairs** — subsets where removing one subset leaves the other connected. This dramatically prunes the search space.
4. Results are memoized in a `DpTable` — a hash table mapping **bitmasks** (which tables are included) to the best plan for that subset.

**Complexity**: O(n·3^n) for n relations. This is fast for up to ~20 relations. For the example above (3 tables, bitmasks 001, 010, 100):
- Base plans: {A}=001, {B}=010, {C}=100
- Try pairs: {A}+{B}=011 (cost?), {A}+{C}=101 (cost?), {B}+{C}=110 (cost?)
- Try triples: {A,B}+{C}=111 (cost?), {A,C}+{B}=111 (cost?), {B,C}+{A}=111 (cost?)
- Pick cheapest 111 plan.

### GOO Fallback for Large Joins

For queries with >20 relations (e.g., auto-generated BI queries), DPhyp's 3^n becomes impractical, and `AdaptiveJoinOrderOptimizer` falls back to **GOO** (Greedy Operator Ordering). With the default join budget of 12 the pipeline never gets that far: a query with more than 12 join relations keeps its join order, because `JoinReorderStage` is skipped. GOO runs only when `sirix.optimizer.maxJoinRelations` is raised above 20:

1. Start with one plan per relation.
2. Find the cheapest connected pair to merge.
3. Replace the pair with a single joined plan.
4. Repeat until one plan remains.

GOO is O(n^3) — always fast, but not guaranteed optimal. In practice, the difference from DPhyp is small for most query shapes.

### The DpTable (`DpTable.java`)

The DP memoization table uses **open-addressing with Fibonacci hashing** — a hash table where collisions are resolved by probing subsequent slots. Fibonacci hashing (`key × 0x9E3779B97F4A7C15L >>> shift`) provides excellent distribution for bitmask keys, minimizing cache misses.

---

## 7. Mesh Population & Selection

### What Is the Mesh?

The **Mesh** (named after Graefe & DeWitt's Exodus optimizer framework) is a data structure that records **all the alternative plans** the optimizer has considered. Think of it as a "decision log" — for each point in the query where a choice exists (index scan vs. sequential scan, join order A vs. B), the Mesh records both alternatives with their costs.

This serves two purposes:
1. **Plan selection**: Pick the cheapest alternative at each decision point.
2. **EXPLAIN output**: Show the user what alternatives were considered (via `sdb:explain($query, 'candidates')`).

### How It's Organized

The Mesh groups alternatives into **equivalence classes**. An equivalence class contains plans that produce the same result but differ in execution strategy:

```
EquivalenceClass #0: "How to access products"
  ├── Alternative A: Sequential scan      (cost: 110,000)
  └── Alternative B: CAS index on price   (cost: 7.34)     ← winner

EquivalenceClass #1: "How to join products × orders"
  ├── Alternative A: Products first, then orders  (cost: 5,000)
  └── Alternative B: Orders first, then products  (cost: 3,200)  ← winner
```

### MeshPopulationStage (`MeshPopulationStage.java`)

Walks the AST and creates equivalence classes:
- For each ForBind with `PREFER_INDEX` annotations: creates class with seq scan + index scan alternatives
- For each Join with cost annotations: creates class with current order + swapped order alternatives
- Tags each AST node with its `MESH_CLASS_ID` for `MeshSelectionStage` to find

### MeshSelectionStage (`MeshSelectionStage.java`)

Walks the AST **bottom-up** (children before parents) and applies the best plan from each equivalence class:

**Why bottom-up?** Because a parent's cost depends on its children's costs. If child node "access products" switches from sequential scan (cost 110,000) to index scan (cost 7.34), the parent join's total cost changes dramatically. By resolving children first, parent decisions see accurate child costs.

For joins, if the best plan has a different ordering than the current AST, `MeshSelectionStage` **physically swaps the join children** — this is one of the few places where the optimizer actually restructures the AST rather than just annotating it.

---

## 8. Index Decomposition (Rules 5-6)

### The Problem

Sometimes a join has one side that can use an index and another side that can't. Or both sides can use *different* indexes. These situations require restructuring the join to exploit the index boundaries.

### Rule 5: Indexed Side Drives the Join

**Scenario**: `products JOIN reviews` where `products` has a CAS index on `price` but `reviews` has no useful index.

**Optimization**: Swap the join inputs so the indexed side (`products`) is the **driving side** (child 0). In a nested-loop or hash join, the driving side is scanned first, and its results probe the other side. When the driving side is small (thanks to the index filter), fewer probes are needed.

**Implementation**: `IndexDecompositionStage.applyRule5()` — when the index sits on child 1, the two inputs are exchanged.

**Operand-order invariant**: a join's comparison (`CostProperties.CMP`) is stated relative to the operand order — child 0 supplies the left operand, child 1 the right. Every stage that exchanges the inputs must therefore reverse the comparison (`a lt b` becomes `b gt a`). Leaving it untouched evaluates the mirrored predicate (`b lt a` where the query asked for `a lt b`), so an inequality join silently returns wrong rows. `QueryPlan.joinComparison()` exposes the operator so plan tests can assert it.

### Rule 6: Intersection Join

**Scenario**: `products JOIN products` (self-join) where both sides of the join use *different* indexes — e.g., one side has a CAS index on `price` and the other has a PATH index on `category`.

**Optimization**: Both sides become index scans, and the join becomes an **intersection** of two index result sets. Both results are already filtered by their respective indexes, so the join only processes the intersection.

**Implementation** (`IndexDecompositionStage.applyRule6()`):
```java
join.setProperty(CostProperties.INTERSECTION_JOIN, true);
propagatePreferIndex(join.getChild(0), MAX_SEARCH_DEPTH);
propagatePreferIndex(join.getChild(1), MAX_SEARCH_DEPTH);
```

### Two-Phase Design

The stage uses a two-phase approach:
1. **Phase 1** (Walker): Annotates joins with decomposition metadata (`DECOMPOSITION_TYPE`, `DECOMPOSITION_INDEX_ID`, etc.). This is a read-only analysis pass.
2. **Phase 2** (Restructuring): Reads the annotations and mutates the AST (swaps children, sets flags). This is a separate post-order walk.

Why two phases? Because the Walker base class traverses the tree top-down and may re-visit mutated children unpredictably. Separating analysis from mutation avoids these issues.

---

## 9. Cost-Driven Routing

### The Gate Metaphor

**`CostDrivenRoutingStage`** (`CostDrivenRoutingStage.java`) translates the cost model's recommendations into **gate signals** that control `IndexMatching`.

Think of it like traffic lights at an intersection:
- **Green light** (`PREFER_INDEX=true`): "Go ahead and use the index."
- **Red light** (`INDEX_GATE_CLOSED=true`): "Don't use the index — sequential scan is cheaper."

When `CostBasedStage` annotates a ForBind with `PREFER_INDEX=false`, `CostDrivenRoutingStage` propagates `INDEX_GATE_CLOSED=true` to **all descendant nodes**. [The Cost Gate Check](#the-cost-gate-check) owns the description of how the index walkers consume that signal.

---

## 10. Vectorized Execution (Not in the Pipeline)

`VectorizedDetectionStage` and `VectorizedRoutingStage` are not installed; the constructor of `SirixOptimizer` explains why
execution uses Brackit's vectorized SPI instead. The sections below describe the retained classes.

### What Is Vectorized Execution?

Traditional query execution processes one row at a time: read a row, check the predicate, output if it matches, repeat. **Vectorized execution** processes rows in **batches** (e.g., 1024 at a time) using CPU SIMD instructions that operate on multiple data elements simultaneously.

For simple scan-filter-project queries (no joins, no grouping), vectorized execution can be 5-10x faster because:
- Fewer function calls (one per batch instead of one per row)
- Better CPU cache utilization (batch fits in L1/L2)
- SIMD instructions process 4-16 comparisons in a single CPU cycle

### VectorizedDetectionStage

Identifies scan-filter-project pipelines eligible for SIMD: a ForBind over `jn:doc()` with simple equality/range predicates and field projections. Complex queries (joins, grouping, subqueries) aren't eligible.

### VectorizedRoutingStage (`VectorizedRoutingStage.java`)

Replaces eligible pipeline subtrees with `VectorizedPipelineExpr` AST nodes. These nodes bypass the normal tuple-at-a-time execution and use columnar batch processing with FSST-aware string comparison (FSST = Fast Static Symbol Table, a string compression scheme).

---

## 11. Index Matching (Physical Rewrite)

### What Happens Here

This is where the optimizer **physically rewrites the AST** to use specific indexes, replacing
eligible subtrees with index calls or `IndexExpr` nodes.

**`IndexMatching`** (inner class in `SirixOptimizer.java`) owns walker priority and admission guards;
its `rewrite` method is the authoritative list. Examples of the index families it matches:

The CAS row-source walker, `JsonCASSourceStep`, precedes the legacy path walkers;
its admission and fallback rules are documented in [Runtime revision routing for CAS lookups](RUNTIME_REVISION_CAS.md).

1. **`JsonCASStep`**: Matches CAS (Content And Structure) indexes for value-based predicates. Their storage representation is documented in [Secondary indexes](ARCHITECTURE.md#secondary-index-types).

2. **`JsonPathStep`**: Matches PATH indexes. These indexes map paths to node keys, enabling efficient path-based access without scanning the entire document. Example: A PATH index on `/[]/item/name` can serve `$x.item.name` field access.

3. **`JsonObjectKeyNameStep`**: Matches NAME indexes on object keys. These enable efficient `$x.fieldName` access when many objects have different key sets.

### The Rewrite

When a walker finds a match, it:
1. Creates an `IndexExpr` AST node with the index definition, database/resource metadata, and filter parameters
2. Replaces the original AST subtree with the `IndexExpr` node
3. At runtime, `IndexExpr` follows the revision and catalogue checks described in
   [Runtime revision routing for CAS lookups](RUNTIME_REVISION_CAS.md)

### The Cost Gate Check

Before applying a legacy path-based rewrite, its walker checks:
```java
if (CostProperties.isIndexGateClosed(astNode)) {
    return astNode;  // Skip — cost model says sequential scan is cheaper
}
```

This is how the cost-based stages communicate their decisions to `IndexMatching`.
Valid-time and CAS row-source walkers use structural admission rules instead.

---

## 12. Statistics Infrastructure

### Why Statistics Matter

Without statistics, the optimizer uses **default estimates** (1% for equality, 33% for range). These are often wildly wrong:
- A status field with 90% of rows having `status='active'` → equality selectivity is 90%, not 1%
- A price field where 99% of values are between 0-100 → `price > 99.5` matches 0.5%, not 33%

Bad estimates lead to bad plans. Statistics fix this.

### Histograms (`Histogram.java`)

A **histogram** summarizes the distribution of values in a field. SirixDB supports two types:

**Equi-width histogram** (default): Divides the value range into N buckets of equal width and counts how many values fall in each bucket. Fast O(1) lookup but can waste resolution on sparse regions.

```
Example: 1000 prices in [0, 100], 10 buckets
Bucket [0,10): 450 values  ← most products are cheap
Bucket [10,20): 200 values
Bucket [20,30): 100 values
...
Bucket [90,100): 5 values  ← few expensive products
```

**Equi-depth histogram**: Each bucket has approximately the same number of values but variable width. Better for skewed data because the dense region gets narrow buckets (more resolution) and the sparse region gets wide buckets.

```
Same data, equi-depth with 4 buckets:
Bucket [0, 3.2): 250 values    ← narrow: dense region, high resolution
Bucket [3.2, 8.5): 250 values  ← narrow
Bucket [8.5, 35): 250 values   ← wider
Bucket [35, 100): 250 values   ← very wide: sparse region
```

**Most-Common-Values (MCV)**: The top-K (default 10) most frequent values are tracked separately with exact frequencies. This handles the common case where a few values dominate:

```
MCVs for status field:
  'active': 9000/10000 = 90%
  'inactive': 800/10000 = 8%
  'pending': 150/10000 = 1.5%

For query "WHERE status = 'active'":
  Without MCV: selectivity = 1/NDV = 1/3 = 33%  (WRONG!)
  With MCV: selectivity = 90%  (CORRECT!)
```

MCVs are subtracted from bucket counts during histogram construction, so the bucket counts only represent the non-MCV distribution. This prevents double-counting when estimating range queries.

### StatisticsCatalog (`StatisticsCatalog.java`)

A singleton LRU cache that maps `(database, resource, field, revision)` to histograms.

**Revision-awareness** — unique to SirixDB's bitemporal architecture:
- **Historical revisions** (revision > 0): No TTL expiry; destructive lifecycle changes follow the [StatisticsCatalog.invalidateDatabase() contract](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/optimizer/stats/StatisticsCatalog.java).
- **Latest revision** (revision = -1): The "current" data changes with writes. These histograms have a 1-hour TTL and are invalidated after commits.

### Automatic Collection

When the optimizer encounters a field with no histogram in the catalog, it records the field for **deferred collection**. After optimization completes, `SirixOptimizer` exposes `collectPendingHistograms()` which callers can invoke to collect histograms asynchronously. The next query against the same field will benefit from the collected histogram.

The collection itself is done by `HistogramCollector` (`HistogramCollector.java`), which:
1. Opens a read-only transaction
2. Walks the document according to the sampling policy in [HistogramCollector](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/optimizer/stats/HistogramCollector.java)
3. Builds a histogram from the sampled values
4. Registers it in the `StatisticsCatalog`

This is analogous to PostgreSQL's `ANALYZE` command, but triggered automatically on cache miss.

### Post-Commit Invalidation

After a write transaction commits, `SirixQueryContext.invalidateStatisticsForResource()` fires:
- Invalidates the latest-revision histograms for the modified resource
- Signals `PlanCache.signalIndexSchemaChange()` to invalidate all cached plans

This ensures that the next query after a data modification gets fresh statistics instead of stale ones from before the write.

---

## 13. Adaptive Re-Optimization

### The Problem

Even with good statistics, cardinality estimates can be wrong. The optimizer might estimate that `price > 9990` matches 10 rows, but at runtime it matches 10,000. If this happens repeatedly, the cached plan is suboptimal.

### The Solution: CardinalityTracker (`CardinalityTracker.java`)

After query execution, callers can report the actual result count. The `CardinalityTracker` compares it to the optimizer's estimate and detects **persistent drift**:

- **Threshold**: 10x mismatch between estimated and actual cardinality
- **Damping**: Must happen 3 consecutive times before acting (a single outlier doesn't trigger invalidation)
- **Action**: Surgical plan cache invalidation — only the specific query's plan is evicted

**Why damping?** Imagine a query that usually returns 100 rows but occasionally returns 10,000 during a batch import. Without damping, the first anomalous execution would evict a good plan. With 3-consecutive damping, transient spikes are ignored.

```java
// Example: CardinalityTracker in action
tracker.record("query@v0", 100, 95, planCache);    // ratio 1.05 — accurate, resets counter
tracker.record("query@v0", 100, 5000, planCache);   // ratio 50 — mismatch #1
tracker.record("query@v0", 100, 4800, planCache);   // ratio 48 — mismatch #2
tracker.record("query@v0", 100, 5200, planCache);   // ratio 52 — mismatch #3 → INVALIDATE!
```

---

## 14. Plan Cache

### Why Cache Plans?

Optimization is relatively fast (typically <5ms), but some applications execute the same query thousands of times per second (dashboards, monitoring, APIs). Caching the optimized AST eliminates redundant optimization work.

**`PlanCache`** (`PlanCache.java`) is a simple LRU cache:

- **Key**: `queryText + "@v" + indexSchemaVersion` — the version suffix ensures plans are invalidated when indexes are created or dropped
- **Capacity**: 128 plans (LRU eviction)
- **Deep copy safety**: Both `get()` and `put()` use `AST.copyTree()` to prevent downstream code from accidentally mutating cached plans

### Schema Version

The `indexSchemaVersion` is a global `AtomicLong` that's incremented whenever indexes change. This makes the cache key version-aware:

```
Before index creation:  "for $x in ..." + "@v0"  → plan without index
After index creation:   "for $x in ..." + "@v1"  → cache miss → re-optimize with index
```

---

## 15. EXPLAIN Function & QueryPlan API

### For Users: sdb:explain()

```xquery
(: Show the optimized plan :)
sdb:explain('for $x in jn:doc("db","res")[] where $x.price > 50 return $x')

(: Show both parsed and optimized plans :)
sdb:explain('for $x in jn:doc("db","res")[] where $x.price > 50 return $x', true())

(: Show all candidate plans from the Mesh :)
sdb:explain('for $x in jn:doc("db","res")[] where $x.price > 50 return $x', 'candidates')
```

### For Developers: QueryPlan API (`QueryPlan.java`)

```java
QueryPlan plan = QueryPlan.explain(query, jsonStore, xmlStore);

// Inspection methods:
plan.usesIndex()                   // Was an IndexExpr actually created? (ground truth)
plan.prefersIndex()                // Did the cost model recommend an index? (recommendation)
plan.indexType()                   // "CAS", "PATH", "NAME", or null
plan.estimatedCardinality()        // How many rows does the optimizer expect?
plan.isIntersectionJoin()          // Was Rule 6 applied?
plan.isDecompositionRestructured() // Were Rules 5 or 6 applied?
plan.joinComparison()              // The first join's comparison, relative to its operand order
plan.isJoinReordered()             // Was DPhyp/GOO join reordering applied?
plan.hasClosedGate()               // Did the cost model close the index gate?
plan.vectorizedRoute()             // "columnar" if SIMD routing applied

// Serialization:
plan.toJSON()                      // Human-readable optimized plan
plan.toVerboseJSON()               // Both parsed and optimized
plan.toCandidatesJSON()            // Plan + all Mesh alternatives
```

**Note**: `usesIndex()` and `prefersIndex()` can differ! The cost model might prefer an index (`PREFER_INDEX=true`), but no matching CAS/PATH/NAME index exists for the specific predicate pattern, so `IndexMatching` doesn't create an `IndexExpr`. `prefersIndex()` reflects the recommendation; `usesIndex()` reflects reality.

---

## 16. Runtime Integration

### SirixPipelineStrategy (`SirixPipelineStrategy.java`)

Extends Brackit's join compilation to support optimizer annotations:

When `INTERSECTION_JOIN=true` is detected on a Join node, forces `skipSort=true` on the hash join operator. This skips the O(n log n) post-probe sort and deduplication — correct for intersection joins because index results are already unique by nodeKey.

### Physical Operators

**`IndexExpr`** (`IndexExpr.java`): Executes PATH, CAS, and NAME lookups through `IndexController` and materializes their results. Its revision, catalogue, and fallback contract is documented in [Runtime revision routing for CAS lookups](RUNTIME_REVISION_CAS.md).

**`VectorizedPipelineExpr`** (`VectorizedPipelineExpr.java`): Replaces simple scan-filter-project pipelines with batch-oriented columnar execution using SIMD instructions.

---

## 17. Testing Strategy

### Four-Tier Approach

The tests are organized by scope:

| Tier | What It Tests | Example | Count |
|------|--------------|---------|-------|
| 1. Unit | Individual components in isolation | `HistogramTest`: Does equi-depth partitioning produce equal-count buckets? | 8 files |
| 2. Stage | One optimizer stage with mock ASTs | `MeshSelectionStageTest`: Does bottom-up selection swap join children correctly? | 6 files |
| 3. Walker | Individual rewrite walkers | `JoinFusionWalkerTest`: Does Rule 1 detect adjacent fusable joins? | 5 files |
| 4. E2E | Full pipeline with real databases | `OptimizerBehavioralE2ETest`: Store 10K rows, create CAS index, verify plan uses it AND results are correct | 4 files |

### The E2E Tests Verify TWO Things

Each E2E test verifies both the **plan** and the **results**:

```java
// 1. Verify the optimizer makes the right decision
QueryPlan plan = QueryPlan.explain(query, store, null);
assertTrue(plan.usesIndex(), "CAS index should be used for 10K rows");
assertEquals("CAS", plan.indexType());

// 2. Verify the query returns correct results
assertEquals("9991 9992 9993 9994 9995 9996 9997 9998 9999 10000",
    executeQuery("... where $x.price gt 9990 order by $x.price return $x.price"));
```

This catches a class of bugs where the optimizer makes a correct decision but the execution produces wrong results (or vice versa).

---

## 18. Glossary

| Term | Definition |
|------|-----------|
| **AST** | Abstract Syntax Tree — tree representation of a parsed query |
| **Cardinality** | Number of rows a query operation produces |
| **CAS Index** | Content And Structure — typed value/path index; see [Secondary indexes](ARCHITECTURE.md#secondary-index-types) for storage |
| **Join budget** | Number of join relations (default 12) above which the exploratory join and mesh stages are skipped; see [Deterministic Work Budgets](#deterministic-work-budgets) |
| **DPhyp** | Dynamic Programming via Hypergraph Partitioning — optimal join ordering algorithm |
| **Equi-depth** | Histogram where each bucket has the same number of values |
| **Equi-width** | Histogram where each bucket spans the same value range |
| **FLWOR** | For-Let-Where-OrderBy-Return — the XQuery/JSONiq loop construct |
| **GOO** | Greedy Operator Ordering — fast fallback for large join graphs |
| **HOT** | Height Optimized Trie — SirixDB's index structure with SIMD search |
| **Index Gate** | Cost-model signal consumed as described in [The Cost Gate Check](#the-cost-gate-check) |
| **JQGM** | JSON Query Graph Model — adaptation of Weiner's XQGM for JSON |
| **MCV** | Most-Common Values — exact frequencies for the K most frequent values |
| **Mesh** | Search space structure grouping equivalent plans into equivalence classes |
| **NDV** | Number of Distinct Values — used for equality selectivity estimation |
| **PATH Index** | Index mapping JSON paths to node keys |
| **PathSummary** | SirixDB structure summarizing all paths in a document with cardinalities |
| **Plan Cache** | LRU cache storing optimized ASTs to avoid redundant optimization |
| **Selectivity** | Fraction of rows passing a predicate (0.0 = matches nothing, 1.0 = matches everything) |
| **SIMD** | Single Instruction Multiple Data — CPU instructions processing multiple values at once |

---

## 19. References

1. **Weiner et al.** "Cost-Based Optimization of Integration Flows" (TU Kaiserslautern, CEUR-WS 2008) — XQGM architecture, 6 rewrite rules, Mesh search space
2. **Moerkotte & Neumann** "Analysis of Two Existing and One New Dynamic Programming Algorithm for the Generation of Optimal Bushy Join Trees without Cross Products" (VLDB 2006) — DPhyp algorithm
3. **Neumann & Radke** "Adaptive Optimization of Very Large Join Queries" (SIGMOD 2018) — GOO fallback for large join graphs
4. **Graefe & DeWitt** "The EXODUS Optimizer Generator" (SIGMOD 1987) — Mesh/equivalence class search space
5. **PostgreSQL** `src/backend/optimizer/path/costsize.c` — Selectivity defaults, exponential backoff for AND, equi-depth histograms, MCV tracking

---

## 20. Code Tour: File Map

```
bundles/sirix-query/src/main/java/io/sirix/query/
├── SirixCompileChain.java              ← Entry point: creates optimizer + translator
├── SirixQueryContext.java              ← Post-commit statistics invalidation
├── compiler/
│   ├── XQExt.java                      ← Extension AST node types (IndexExpr, VectorizedPipelineExpr)
│   ├── translator/
│   │   ├── SirixTranslator.java        ← Converts optimized AST → physical operators
│   │   └── SirixPipelineStrategy.java  ← Intersection join: forces hash mode on TableJoin
│   ├── expression/
│   │   ├── IndexExpr.java              ← Physical operator: reads from CAS/PATH/NAME index
│   │   └── VectorizedPipelineExpr.java ← Physical operator: SIMD batch scan-filter-project
│   └── optimizer/
│       ├── SirixOptimizer.java         ← Owns stage registration and exploratory join/mesh budget
│       ├── PlanCache.java              ← LRU cache: queryText+schemaVersion → optimized AST
│       ├── CardinalityTracker.java     ← Detects estimate-vs-actual drift, invalidates stale plans
│       │
│       │  ── Stages (order and full list: section 3, Stage Inventory) ──
│       ├── HashMembershipStage.java    ← Semi-join and anti-join as a hash membership test
│       ├── JoinKeyPreferenceStage.java ← Prefer an equality as the join key
│       ├── AstDumpStage.java           ← Debug output of the tree
│       ├── ArrayCountToSizeStage.java  ← count(E[]) → stored array size
│       ├── JqgmRewriteStage.java       ← Logical rewrites (Rules 1-3)
│       ├── CostBasedStage.java         ← Cost analysis + histogram auto-collection
│       ├── JoinReorderStage.java       ← DPhyp/GOO join ordering
│       ├── MeshPopulationStage.java    ← Record plan alternatives in Mesh
│       ├── MeshSelectionStage.java     ← Pick best plan per equivalence class
│       ├── IndexDecompositionStage.java ← Rules 5-6 (join restructuring at index boundaries)
│       ├── CostDrivenRoutingStage.java ← Propagate INDEX_GATE_CLOSED flags
│       ├── IndexRoutedSourceStage.java ← jn:open-bitemporal as a projection scan
│       ├── GroupAggregateDetectionStage.java           ← Grouped aggregates over a projection
│       ├── CorrelatedGroupAggregateDetectionStage.java ← … with a source that depends on an outer loop
│       ├── JoinedGroupAggregateDetectionStage.java     ← … over an equality join of columns
│       ├── RowMaterializeDetectionStage.java           ← Record constructors over covered fields
│       ├── SortedScanDetectionStage.java               ← Ordered scans over projected fields
│       ├── ComputedAggregateDetectionStage.java        ← Aggregates over arithmetic
│       ├── CheapFirstConjunctStage.java                ← Cheap conjuncts first
│       ├── LetMaterializationStage.java                ← Compute a repeated pure let once
│       ├── BudgetSheddable.java        ← Marks the stages that the join budget can skip
│       ├── VectorizedDetectionStage.java ← Not installed; see SirixOptimizer
│       ├── VectorizedRoutingStage.java ← Not installed; see SirixOptimizer
│       │
│       │  ── Join Ordering ──
│       ├── join/
│       │   ├── AdaptiveJoinOrderOptimizer.java ← DPhyp (≤20 rels) + GOO (>20 rels)
│       │   ├── JoinGraph.java          ← Relations + join predicates as a graph
│       │   ├── JoinPlan.java           ← Node in the join plan tree
│       │   ├── JoinEdge.java           ← Edge connecting two relations
│       │   └── DpTable.java            ← Bitmask → best plan (Fibonacci hashing)
│       │
│       │  ── Search Space ──
│       ├── mesh/
│       │   ├── Mesh.java               ← Groups equivalent plans into classes
│       │   ├── EquivalenceClass.java   ← Set of alternative plans with best-cost tracking
│       │   └── PlanAlternative.java    ← Single (plan, cost) pair
│       │
│       │  ── Statistics & Cost Model ──
│       ├── stats/
│       │   ├── CostProperties.java     ← All 40+ AST property key constants
│       │   ├── JsonCostModel.java      ← Sequential scan vs. index scan cost formulas
│       │   ├── SelectivityEstimator.java ← Predicate selectivity (defaults + histogram + MCV)
│       │   ├── CardinalityEstimator.java ← FLWOR pipeline cardinality propagation
│       │   ├── Histogram.java          ← Equi-width + equi-depth + MCV tracking
│       │   ├── HistogramCollector.java  ← Samples data and builds histograms (like ANALYZE)
│       │   ├── StatisticsCatalog.java  ← Revision-aware histogram LRU cache
│       │   ├── SirixStatisticsProvider.java ← PathSummary-backed cardinality + index lookup
│       │   ├── StatisticsProvider.java ← Interface for statistics providers
│       │   ├── IndexInfo.java          ← Metadata about available indexes
│       │   └── BaseProfile.java        ← Physical statistics profile per JSON path
│       │
│       │  ── Rewrite Walkers ──
│       └── walker/
│           └── json/
│               ├── JoinFusionWalker.java         ← Rule 1: Fuse adjacent binary joins
│               ├── SelectJoinFusionWalker.java    ← Rule 2: Push predicates into joins
│               ├── SelectAccessFusionWalker.java  ← Rule 3: Push predicates into access ops
│               ├── JoinCommutativityWalker.java   ← Rule 4: Swap join sides by cost (used by no stage)
│               ├── JoinDecompositionWalker.java   ← Rules 5-6: Annotate index decomposition
│               ├── CostBasedJoinReorder.java      ← Extract join groups for DPhyp
│               ├── AbstractJsonPathWalker.java    ← Base class for index matching
│               ├── JsonCASSourceStep.java         ← CAS row sources (see runtime revision reference)
│               ├── JsonCASStep.java               ← Match CAS indexes to predicates
│               ├── JsonPathStep.java              ← Match PATH indexes to field access
│               └── JsonObjectKeyNameStep.java     ← Match NAME indexes to object keys
│
└── function/sdb/explain/
    ├── Explain.java                    ← sdb:explain() XQuery function
    ├── QueryPlan.java                  ← Programmatic plan inspection API
    └── QueryPlanSerializer.java        ← Converts AST → human-readable JSON
```

// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Scoped read-plan memory analysis for batch Cypher execution (#2341).
//!
//! Computes conservative, zero-ABI-impact annotations once per batch execution
//! root:
//! - Dead graph-slot liveness at `ProjectExec` so unreferenced `NodeRecord` /
//!   `RelRecord` slots are dropped before downstream blocking operators and
//!   spill files.
//! - Required property sets for `SeqNodeScan`, `IndexNode*`,
//!   `AdjacencyExpandExec`, and `NodeColumnLookupExec`.
//! - Late materialization split points at `TopNExec` and finite `LimitExec`,
//!   deferring `RETURN`-only wide properties until surviving rows are selected.
//! - Guaranteed input ordering for `O(1)`-memory streaming `DistinctExec` and
//!   `AggregateExec`.

use crate::memory_ledger::QueryMemoryAccount;
use crate::pipeline::{runtime_checkpoint, BindingBatch};
use crate::store::GraphExecutionRead;
use hawdb_core::{Catalog, HawDBError, IndexKind, Result, RuntimeTaskContext, Value};
use hawdb_plan_cypher::{
    AggregateFunction, AggregateTarget, GraphEntityKind, GraphGroupKeys, GraphMatchNode,
    GraphMatchProgram, GraphMatchStep, NodeProjectionAccess, PhysicalPlan, PlanChildren, Predicate,
    Projection, ProjectionExpression, ScalarBinaryOp, SortItem, SortKey,
};
use hawdb_storage_contracts::read_view::{
    AdmittedNodeRead, AdmittedRelationshipRead, ControlledGraphReadAllocator,
};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::rc::Rc;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Need {
    /// Whole entity record (all properties).
    Whole,
    /// Identity/labels plus only these properties.
    Properties(BTreeSet<String>),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Demand(BTreeMap<String, Need>);

impl Demand {
    fn whole(&mut self, variable: &str) {
        self.0.insert(variable.to_string(), Need::Whole);
    }

    fn identity(&mut self, variable: &str) {
        self.0
            .entry(variable.to_string())
            .or_insert_with(|| Need::Properties(BTreeSet::new()));
    }

    fn property(&mut self, variable: &str, property: &str) {
        let need = self
            .0
            .entry(variable.to_string())
            .or_insert_with(|| Need::Properties(BTreeSet::new()));
        if let Need::Properties(properties) = need {
            properties.insert(property.to_string());
        }
    }

    fn merge(&mut self, other: &Demand) {
        for (variable, need) in &other.0 {
            match need {
                Need::Whole => self.whole(variable),
                Need::Properties(properties) => {
                    self.identity(variable);
                    for property in properties {
                        self.property(variable, property);
                    }
                }
            }
        }
    }

    fn propagate_need(&mut self, variable: &str, need: Option<&Need>) {
        match need {
            None => self.identity(variable),
            Some(Need::Properties(properties)) => {
                self.identity(variable);
                for property in properties {
                    self.property(variable, property);
                }
            }
            Some(Need::Whole) => self.whole(variable),
        }
    }

    fn projection(&self, variable: &str) -> Option<BTreeSet<String>> {
        match self.0.get(variable) {
            None => Some(BTreeSet::new()),
            Some(Need::Properties(properties)) => Some(properties.clone()),
            Some(Need::Whole) => None,
        }
    }
}

/// Deferred properties to hydrate on surviving rows emitted by `TopNExec` or
/// finite `LimitExec`. `None` means the whole record must be hydrated.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DeferredHydration {
    pub(crate) nodes: BTreeMap<String, Option<BTreeSet<String>>>,
    pub(crate) relationships: BTreeMap<String, Option<BTreeSet<String>>>,
    /// Deferred `ProjectExec` items evaluated right after hydration when
    /// `TopNExec` / `LimitExec` wraps `ProjectExec -> Subplan`.
    pub(crate) post_project_items: Vec<Projection>,
    /// Optional live graph slots to retain after `post_project_items` are
    /// materialized; `Some(empty)` drops all graph slots.
    pub(crate) post_project_live_slots: Option<BTreeSet<String>>,
}

impl DeferredHydration {
    pub(crate) fn is_empty(&self) -> bool {
        self.nodes.is_empty() && self.relationships.is_empty() && self.post_project_items.is_empty()
    }
}

/// Tighter per-variable projections for `GraphMatchExec` when late
/// materialization splits demand across an enclosing `TopNExec` / `LimitExec`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct GraphMatchProjectionOverride {
    pub(crate) projected_nodes: BTreeMap<String, BTreeSet<String>>,
    pub(crate) projected_relationships: BTreeMap<String, BTreeSet<String>>,
}

#[derive(Debug, Default)]
pub(crate) struct PlanMemoryAnnotations {
    covered_nodes: HashSet<usize>,
    /// Live graph variable names that must survive out of `ProjectExec`.
    /// Empty set means both `nodes` and `relationships` can be cleared.
    project_live_slots: HashMap<usize, BTreeSet<String>>,
    /// Reduced projection list for a `ProjectExec` directly underneath
    /// `TopNExec` / finite `LimitExec` when non-sort-key wide graph items are
    /// deferred to post-TopN/Limit hydration.
    project_early_items: HashMap<usize, Vec<Projection>>,
    /// Required node properties for scan / lookup / expand target variables.
    node_property_projections: HashMap<usize, BTreeSet<String>>,
    /// Required relationship properties for `AdjacencyExpandExec`.
    rel_property_projections: HashMap<usize, BTreeSet<String>>,
    /// Tighter projections for `GraphMatchExec` under late materialization.
    graph_match_overrides: HashMap<usize, GraphMatchProjectionOverride>,
    /// Deferred hydration to apply on surviving rows emitted by `TopNExec`/`LimitExec`.
    deferred_hydration: HashMap<usize, DeferredHydration>,
    /// `DistinctExec` nodes whose input is guaranteed ordered on all output value columns.
    ordered_distinct: HashSet<usize>,
    /// `AggregateExec` nodes whose input is guaranteed ordered on all group keys.
    ordered_aggregate: HashSet<usize>,
}

fn plan_ptr(plan: &PhysicalPlan) -> usize {
    plan as *const PhysicalPlan as usize
}

fn record_covered(plan: &PhysicalPlan, covered: &mut HashSet<usize>) {
    covered.insert(plan_ptr(plan));
    match plan.children() {
        PlanChildren::None => {}
        PlanChildren::Unary(input) => record_covered(input, covered),
        PlanChildren::Binary(left, right) => {
            record_covered(left, covered);
            record_covered(right, covered);
        }
    }
}

impl PlanMemoryAnnotations {
    pub(crate) fn analyze(
        root: &PhysicalPlan,
        catalog: &Catalog,
        store: &dyn GraphExecutionRead,
        prune_root_project: bool,
    ) -> Self {
        let mut annotations = Self::default();
        record_covered(root, &mut annotations.covered_nodes);
        if returns_values(root) {
            analyze_demand(
                root,
                Demand::default(),
                false,
                prune_root_project,
                &mut annotations,
            );
        }
        analyze_ordering(root, catalog, store, &mut annotations);
        annotations
    }

    pub(crate) fn contains_node(&self, plan: &PhysicalPlan) -> bool {
        self.covered_nodes.contains(&plan_ptr(plan))
    }

    pub(crate) fn project_live_slots(&self, plan: &PhysicalPlan) -> Option<&BTreeSet<String>> {
        self.project_live_slots.get(&plan_ptr(plan))
    }

    pub(crate) fn project_early_items(&self, plan: &PhysicalPlan) -> Option<&[Projection]> {
        self.project_early_items
            .get(&plan_ptr(plan))
            .map(Vec::as_slice)
    }

    pub(crate) fn node_property_projection(
        &self,
        plan: &PhysicalPlan,
    ) -> Option<&BTreeSet<String>> {
        self.node_property_projections.get(&plan_ptr(plan))
    }

    pub(crate) fn rel_property_projection(&self, plan: &PhysicalPlan) -> Option<&BTreeSet<String>> {
        self.rel_property_projections.get(&plan_ptr(plan))
    }

    pub(crate) fn graph_match_override(
        &self,
        plan: &PhysicalPlan,
    ) -> Option<&GraphMatchProjectionOverride> {
        self.graph_match_overrides.get(&plan_ptr(plan))
    }

    pub(crate) fn deferred_hydration(&self, plan: &PhysicalPlan) -> Option<&DeferredHydration> {
        self.deferred_hydration.get(&plan_ptr(plan))
    }

    pub(crate) fn is_ordered_distinct(&self, plan: &PhysicalPlan) -> bool {
        self.ordered_distinct.contains(&plan_ptr(plan))
    }

    pub(crate) fn is_ordered_aggregate(&self, plan: &PhysicalPlan) -> bool {
        self.ordered_aggregate.contains(&plan_ptr(plan))
    }
}

thread_local! {
    static ACTIVE_ANNOTATIONS: RefCell<Vec<Rc<PlanMemoryAnnotations>>> = const { RefCell::new(Vec::new()) };
}

pub struct ActivePlanAnnotationsGuard {
    pushed: bool,
}

impl Drop for ActivePlanAnnotationsGuard {
    fn drop(&mut self) {
        if self.pushed {
            ACTIVE_ANNOTATIONS.with(|stack| {
                stack.borrow_mut().pop();
            });
        }
    }
}

/// Installs `PlanMemoryAnnotations` for a values-only query stream (such as
/// `execute_with_request_stream`) where top-level `ProjectExec` graph slots are
/// never observed by the caller and can be pruned immediately (#2341).
pub fn enter_values_stream_plan_annotations(
    plan: &PhysicalPlan,
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
) -> ActivePlanAnnotationsGuard {
    enter_plan_annotations_with_mode(plan, catalog, store, true)
}

/// Installs `PlanMemoryAnnotations` for `plan` if no enclosing scope already
/// covers it. Recursive descendant executions inherit the root analysis in O(1).
pub(crate) fn enter_plan_annotations(
    plan: &PhysicalPlan,
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
) -> ActivePlanAnnotationsGuard {
    enter_plan_annotations_with_mode(plan, catalog, store, false)
}

fn enter_plan_annotations_with_mode(
    plan: &PhysicalPlan,
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    prune_root_project: bool,
) -> ActivePlanAnnotationsGuard {
    let already_covered = ACTIVE_ANNOTATIONS.with(|stack| {
        stack
            .borrow()
            .last()
            .is_some_and(|active| active.contains_node(plan))
    });
    if already_covered {
        return ActivePlanAnnotationsGuard { pushed: false };
    }
    let annotations = Rc::new(PlanMemoryAnnotations::analyze(
        plan,
        catalog,
        store,
        prune_root_project,
    ));
    ACTIVE_ANNOTATIONS.with(|stack| {
        stack.borrow_mut().push(annotations);
    });
    ActivePlanAnnotationsGuard { pushed: true }
}

pub(crate) fn with_active_annotations<R>(f: impl FnOnce(Option<&PlanMemoryAnnotations>) -> R) -> R {
    ACTIVE_ANNOTATIONS.with(|stack| {
        let borrowed = stack.borrow();
        f(borrowed.last().map(Rc::as_ref))
    })
}

pub(crate) fn active_project_live_slots(plan: &PhysicalPlan) -> Option<BTreeSet<String>> {
    with_active_annotations(|a| a.and_then(|a| a.project_live_slots(plan).cloned()))
}

pub(crate) fn active_project_early_items(plan: &PhysicalPlan) -> Option<Vec<Projection>> {
    with_active_annotations(|a| a.and_then(|a| a.project_early_items(plan).map(ToOwned::to_owned)))
}

pub(crate) fn active_node_property_projection(plan: &PhysicalPlan) -> Option<BTreeSet<String>> {
    with_active_annotations(|a| a.and_then(|a| a.node_property_projection(plan).cloned()))
}

pub(crate) fn active_rel_property_projection(plan: &PhysicalPlan) -> Option<BTreeSet<String>> {
    with_active_annotations(|a| a.and_then(|a| a.rel_property_projection(plan).cloned()))
}

pub(crate) fn active_graph_match_override(
    plan: &PhysicalPlan,
) -> Option<GraphMatchProjectionOverride> {
    with_active_annotations(|a| a.and_then(|a| a.graph_match_override(plan).cloned()))
}

pub(crate) fn active_deferred_hydration(plan: &PhysicalPlan) -> Option<DeferredHydration> {
    with_active_annotations(|a| a.and_then(|a| a.deferred_hydration(plan).cloned()))
}

pub(crate) fn active_is_ordered_distinct(plan: &PhysicalPlan) -> bool {
    with_active_annotations(|a| a.is_some_and(|a| a.is_ordered_distinct(plan)))
}

pub(crate) fn active_is_ordered_aggregate(plan: &PhysicalPlan) -> bool {
    with_active_annotations(|a| a.is_some_and(|a| a.is_ordered_aggregate(plan)))
}

/// Hydrates deferred properties (or full records) onto surviving rows emitted
/// by `TopNExec` or finite `LimitExec`, and materializes any deferred
/// projection items that were hoisted across the `TopNExec` / `LimitExec`.
pub(crate) fn hydrate_deferred_batch(
    batch: &mut BindingBatch,
    hydration: &DeferredHydration,
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    account: &QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<()> {
    if hydration.is_empty() || batch.is_empty() {
        return Ok(());
    }
    for binding in batch.iter_mut() {
        runtime_checkpoint(task_context)?;
        for (variable, props) in &hydration.nodes {
            let Some(existing) = binding.nodes.get(variable) else {
                continue;
            };
            let node_id = existing.id;
            match props {
                None => {
                    let mut admit = |bytes| {
                        crate::store::admit_graph_read(account, task_context, bytes).map(Some)
                    };
                    let mut allocator = ControlledGraphReadAllocator::new(&mut admit, task_context);
                    match store.node_with_allocation(node_id, None, &mut allocator)? {
                        AdmittedNodeRead::Node(admitted) => {
                            let (full, _alloc) = admitted.into_parts();
                            binding.nodes.insert_arc(variable.clone(), Arc::new(full));
                        }
                        AdmittedNodeRead::Missing | AdmittedNodeRead::Stopped => {
                            return Err(HawDBError::Execution(format!(
                                "deferred node hydration failed: node {} unavailable",
                                node_id.0
                            )));
                        }
                    }
                }
                Some(missing_props) => {
                    let needed: BTreeSet<String> = missing_props
                        .iter()
                        .filter(|prop| !existing.properties.contains_key(prop.as_str()))
                        .cloned()
                        .collect();
                    if needed.is_empty() {
                        continue;
                    }
                    let mut admit = |bytes| {
                        let _ = crate::store::admit_graph_read(account, task_context, bytes)?;
                        Ok(())
                    };
                    let Some(projected) =
                        store.projected_node_owned_admitted(node_id, None, &needed, &mut admit)?
                    else {
                        return Err(HawDBError::Execution(format!(
                            "deferred node hydration failed: node {} unavailable",
                            node_id.0
                        )));
                    };
                    if let Some(target) = binding.nodes.get_mut(variable) {
                        for (k, v) in projected.properties {
                            target.properties.insert(k, v);
                        }
                    }
                }
            }
        }
        for (variable, props) in &hydration.relationships {
            let Some(existing) = binding.relationships.get(variable) else {
                continue;
            };
            let rel_id = existing.id;
            match props {
                None => {
                    let mut admit = |bytes| {
                        crate::store::admit_graph_read(account, task_context, bytes).map(Some)
                    };
                    let mut allocator = ControlledGraphReadAllocator::new(&mut admit, task_context);
                    match store.relationship_with_allocation(rel_id, &mut allocator)? {
                        AdmittedRelationshipRead::Relationship(admitted) => {
                            let (full, _alloc) = admitted.into_parts();
                            binding
                                .relationships
                                .insert_arc(variable.clone(), Arc::new(full));
                        }
                        AdmittedRelationshipRead::Missing | AdmittedRelationshipRead::Stopped => {
                            return Err(HawDBError::Execution(format!(
                                "deferred relationship hydration failed: relationship {} unavailable",
                                rel_id.0
                            )));
                        }
                    }
                }
                Some(missing_props) => {
                    let needed: BTreeSet<String> = missing_props
                        .iter()
                        .filter(|prop| !existing.properties.contains_key(prop.as_str()))
                        .cloned()
                        .collect();
                    if needed.is_empty() {
                        continue;
                    }
                    let mut admit = |bytes| {
                        crate::store::admit_graph_read(account, task_context, bytes).map(Some)
                    };
                    let mut allocator = ControlledGraphReadAllocator::new(&mut admit, task_context);
                    match store.projected_relationship_with_allocation(
                        rel_id,
                        &needed,
                        &mut allocator,
                    )? {
                        AdmittedRelationshipRead::Relationship(admitted) => {
                            let (projected, _alloc) = admitted.into_parts();
                            if let Some(target) = binding.relationships.get_mut(variable) {
                                for (k, v) in projected.properties {
                                    target.properties.insert(k, v);
                                }
                            }
                        }
                        AdmittedRelationshipRead::Missing | AdmittedRelationshipRead::Stopped => {
                            return Err(HawDBError::Execution(format!(
                                "deferred relationship hydration failed: relationship {} unavailable",
                                rel_id.0
                            )));
                        }
                    }
                }
            }
        }
        if !hydration.post_project_items.is_empty() {
            for item in &hydration.post_project_items {
                let optional_null_var = match &item.expression {
                    ProjectionExpression::Property { variable, .. }
                    | ProjectionExpression::Variable { variable } => {
                        !binding.nodes.contains_key(variable)
                            && !binding.relationships.contains_key(variable)
                    }
                    _ => false,
                };
                let value = if optional_null_var {
                    hawdb_core::Value::Null
                } else {
                    crate::expression::evaluate_projection_expression(
                        &item.expression,
                        catalog,
                        binding,
                    )?
                };
                binding.values.insert(item.name.clone(), value);
            }
        }
        if let Some(keep) = &hydration.post_project_live_slots {
            binding.nodes.retain_keys(keep);
            binding.relationships.retain_keys(keep);
        }
    }
    Ok(())
}

/// True when the root query delivers only scalar `Binding.values` columns and
/// never returns native `GraphSlots` directly to an external caller.
fn returns_values(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::ProjectExec { .. } => true,
        PhysicalPlan::AggregateExec { graph_keys, .. } => !graph_keys.retains_slots(),
        PhysicalPlan::LimitExec { input, .. }
        | PhysicalPlan::DistinctExec { input }
        | PhysicalPlan::SortExec { input, .. }
        | PhysicalPlan::TopNExec { input, .. }
        | PhysicalPlan::FilterExec { input, .. } => returns_values(input),
        _ => false,
    }
}

/// Collects native node and relationship variables directly bound by `plan`
/// without crossing a value-only projection or aggregation boundary.
#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn collect_native_graph_vars(
    plan: &PhysicalPlan,
    nodes: &mut BTreeSet<String>,
    rels: &mut BTreeSet<String>,
) -> bool {
    match plan {
        PhysicalPlan::SeqNodeScan { variable, .. }
        | PhysicalPlan::RelationshipSeededNodeScan { variable, .. }
        | PhysicalPlan::IndexNodeSeek { variable, .. }
        | PhysicalPlan::IndexNodeMultiSeek { variable, .. }
        | PhysicalPlan::IndexNodeCompositeSeek { variable, .. }
        | PhysicalPlan::IndexNodeCompositeRangeSeek { variable, .. }
        | PhysicalPlan::IndexNodeRangeSeek { variable, .. }
        | PhysicalPlan::IndexNodeTextSeek { variable, .. }
        | PhysicalPlan::IndexNodeUnionSeek { variable, .. } => {
            nodes.insert(variable.clone());
            true
        }
        PhysicalPlan::GraphSeedScan {
            variable,
            score_column,
            ..
        } => {
            if variable == score_column {
                return false;
            }
            nodes.insert(variable.clone());
            true
        }
        PhysicalPlan::VectorIndexScan(scan) => {
            if scan.variable == scan.distance_column {
                return false;
            }
            nodes.insert(scan.variable.clone());
            true
        }
        PhysicalPlan::AdjacencyExpandExec {
            rel_variable,
            target_variable,
            min_hops,
            max_hops,
            input,
            ..
        } => {
            nodes.insert(target_variable.clone());
            if let Some(rel) = rel_variable
                && *min_hops == 1
                && *max_hops == 1
            {
                rels.insert(rel.clone());
            }
            collect_native_graph_vars(input, nodes, rels)
        }
        PhysicalPlan::GraphMatchExec { program, input } => {
            for import in &program.imports {
                if import.kind == GraphEntityKind::Node {
                    nodes.insert(import.variable.clone());
                }
            }
            for step in &program.steps {
                match step {
                    GraphMatchStep::Node(node) => {
                        nodes.insert(node.variable.clone());
                    }
                    GraphMatchStep::Expand {
                        relationship,
                        target,
                        min_hops,
                        max_hops,
                        ..
                    } => {
                        nodes.insert(target.variable.clone());
                        if let Some(rel) = relationship
                            && *min_hops == 1
                            && *max_hops == 1
                        {
                            rels.insert(rel.clone());
                        }
                    }
                    GraphMatchStep::ShortestPath(_) => {}
                }
            }
            if let Some(input) = input {
                collect_native_graph_vars(input, nodes, rels)
            } else {
                true
            }
        }
        PhysicalPlan::FilterExec { input, .. }
        | PhysicalPlan::AdjacencyExistsExec { input, .. }
        | PhysicalPlan::OptionalDegreeExec { input, .. } => {
            collect_native_graph_vars(input, nodes, rels)
        }
        PhysicalPlan::NodeColumnLookupExec {
            variable, input, ..
        } => {
            nodes.insert(variable.clone());
            collect_native_graph_vars(input, nodes, rels)
        }
        PhysicalPlan::HashJoinExec { left, right, .. }
        | PhysicalPlan::NodeCartesianProductExec { left, right } => {
            collect_native_graph_vars(left, nodes, rels)
                && collect_native_graph_vars(right, nodes, rels)
        }
        _ => false,
    }
}

fn split_late_materialization(
    input: &PhysicalPlan,
    upper_demand: &Demand,
    own_demand: &Demand,
    has_deferred_ancestor: bool,
) -> Option<(Demand, DeferredHydration)> {
    // Only split once per linear path to avoid stacked point-read hydrations.
    if has_deferred_ancestor || upper_demand.0.is_empty() {
        return None;
    }
    let mut native_nodes = BTreeSet::new();
    let mut native_rels = BTreeSet::new();
    if !collect_native_graph_vars(input, &mut native_nodes, &mut native_rels) {
        return None;
    }
    let mut early = own_demand.clone();
    let mut deferred = DeferredHydration::default();
    for (variable, upper_need) in &upper_demand.0 {
        let is_node = native_nodes.contains(variable);
        let is_rel = !is_node && native_rels.contains(variable);
        if !is_node && !is_rel {
            // Non-native variable (scalar column): keep its demand intact.
            match upper_need {
                Need::Whole => early.whole(variable),
                Need::Properties(props) => {
                    early.identity(variable);
                    for p in props {
                        early.property(variable, p);
                    }
                }
            }
            continue;
        }
        // Preserve slot identity below TopN/Limit so NodeId/RelId survives.
        early.identity(variable);
        let own_need = own_demand.0.get(variable);
        match (own_need, upper_need) {
            (Some(Need::Whole), _) => {
                // Already needed in full below TopN/Limit.
            }
            (_, Need::Whole) => {
                if is_node {
                    deferred.nodes.insert(variable.clone(), None);
                } else {
                    deferred.relationships.insert(variable.clone(), None);
                }
            }
            (Some(Need::Properties(own_props)), Need::Properties(upper_props)) => {
                let extra: BTreeSet<String> = upper_props.difference(own_props).cloned().collect();
                if !extra.is_empty() {
                    if is_node {
                        deferred.nodes.insert(variable.clone(), Some(extra));
                    } else {
                        deferred.relationships.insert(variable.clone(), Some(extra));
                    }
                }
            }
            (None, Need::Properties(upper_props)) => {
                if !upper_props.is_empty() {
                    if is_node {
                        deferred
                            .nodes
                            .insert(variable.clone(), Some(upper_props.clone()));
                    } else {
                        deferred
                            .relationships
                            .insert(variable.clone(), Some(upper_props.clone()));
                    }
                }
            }
        }
    }
    if deferred.is_empty() {
        None
    } else {
        Some((early, deferred))
    }
}

struct SplitProjectUnderLimit {
    early_items: Vec<Projection>,
    inner_live_slots: BTreeSet<String>,
    early_demand: Demand,
    deferred: DeferredHydration,
}

fn collect_sort_columns(items: &[SortItem], cols: &mut BTreeSet<String>) {
    for item in items {
        match &item.key {
            SortKey::Column(name) => {
                cols.insert(name.clone());
            }
            SortKey::Expression(expr) => collect_expr_columns(expr, cols),
            SortKey::Property { .. } | SortKey::Id { .. } => {}
        }
    }
}

fn collect_expr_columns(expr: &ProjectionExpression, cols: &mut BTreeSet<String>) {
    let mut demand = Demand::default();
    expression_demand(expr, &mut demand);
    for name in demand.0.into_keys() {
        cols.insert(name);
    }
}

fn split_project_under_limit_or_topn(
    proj_items: &[Projection],
    subplan: &PhysicalPlan,
    upper_demand: &Demand,
    sort_items: &[SortItem],
    prune_project_slots: bool,
    has_deferred_ancestor: bool,
) -> Option<SplitProjectUnderLimit> {
    if has_deferred_ancestor {
        return None;
    }
    let mut native_nodes = BTreeSet::new();
    let mut native_rels = BTreeSet::new();
    if !collect_native_graph_vars(subplan, &mut native_nodes, &mut native_rels) {
        return None;
    }
    // Require unique output names so deferred insertion into `binding.values`
    // matches `ProjectExec` semantics identically.
    let mut seen_names = HashSet::with_capacity(proj_items.len());
    for item in proj_items {
        if !seen_names.insert(item.name.as_str()) {
            return None;
        }
    }
    let mut sort_columns = BTreeSet::new();
    collect_sort_columns(sort_items, &mut sort_columns);

    let mut early_items = Vec::new();
    let mut deferred_items = Vec::new();
    let mut deferred_demand = Demand::default();
    let mut early_demand = Demand::default();
    sort_items_demand(sort_items, &mut early_demand);

    // Preserve any native graph variables referenced directly above TopN/Limit.
    for (var, need) in &upper_demand.0 {
        if native_nodes.contains(var) || native_rels.contains(var) {
            match need {
                Need::Properties(props) => {
                    for p in props {
                        deferred_demand.property(var, p);
                    }
                    early_demand.identity(var);
                }
                Need::Whole => {
                    deferred_demand.whole(var);
                    early_demand.identity(var);
                }
            }
        }
    }

    for item in proj_items {
        let is_deferrable_graph_expr = !sort_columns.contains(&item.name)
            && match &item.expression {
                ProjectionExpression::Property { variable, .. }
                | ProjectionExpression::Variable { variable } => {
                    native_nodes.contains(variable) || native_rels.contains(variable)
                }
                _ => false,
            };
        if is_deferrable_graph_expr {
            expression_demand(&item.expression, &mut deferred_demand);
            match &item.expression {
                ProjectionExpression::Property { variable, .. }
                | ProjectionExpression::Variable { variable } => {
                    early_demand.identity(variable);
                }
                _ => {}
            }
            deferred_items.push(item.clone());
        } else {
            expression_demand(&item.expression, &mut early_demand);
            early_items.push(item.clone());
        }
    }

    if deferred_items.is_empty() {
        return None;
    }
    // Decline splitting if any early projection writes a column alias with the
    // same name as a deferred graph variable.
    if early_items
        .iter()
        .any(|item| deferred_demand.0.contains_key(&item.name))
    {
        return None;
    }

    let mut deferred = DeferredHydration {
        post_project_items: deferred_items,
        post_project_live_slots: prune_project_slots.then(|| {
            upper_demand
                .0
                .keys()
                .filter(|v| native_nodes.contains(*v) || native_rels.contains(*v))
                .cloned()
                .collect()
        }),
        ..DeferredHydration::default()
    };

    for (variable, upper_need) in &deferred_demand.0 {
        let is_node = native_nodes.contains(variable);
        let is_rel = native_rels.contains(variable);
        if !is_node && !is_rel {
            continue;
        }
        let early_need = early_demand.0.get(variable);
        match upper_need {
            Need::Whole => {
                if !matches!(early_need, Some(Need::Whole)) {
                    if is_node {
                        deferred.nodes.insert(variable.clone(), None);
                    } else {
                        deferred.relationships.insert(variable.clone(), None);
                    }
                }
            }
            Need::Properties(upper_props) => {
                if upper_props.is_empty() {
                    continue;
                }
                match early_need {
                    Some(Need::Whole) => {}
                    Some(Need::Properties(early_props)) => {
                        let missing: BTreeSet<String> =
                            upper_props.difference(early_props).cloned().collect();
                        if !missing.is_empty() {
                            if is_node {
                                deferred.nodes.insert(variable.clone(), Some(missing));
                            } else {
                                deferred
                                    .relationships
                                    .insert(variable.clone(), Some(missing));
                            }
                        }
                    }
                    None => {
                        if is_node {
                            deferred
                                .nodes
                                .insert(variable.clone(), Some(upper_props.clone()));
                        } else {
                            deferred
                                .relationships
                                .insert(variable.clone(), Some(upper_props.clone()));
                        }
                    }
                }
            }
        }
    }

    if deferred.nodes.is_empty() && deferred.relationships.is_empty() {
        return None;
    }

    let mut inner_live_slots: BTreeSet<String> = early_demand
        .0
        .keys()
        .filter(|v| native_nodes.contains(*v) || native_rels.contains(*v))
        .cloned()
        .collect();
    for var in deferred.nodes.keys().chain(deferred.relationships.keys()) {
        inner_live_slots.insert(var.clone());
    }

    Some(SplitProjectUnderLimit {
        early_items,
        inner_live_slots,
        early_demand,
        deferred,
    })
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn analyze_demand(
    plan: &PhysicalPlan,
    mut demand: Demand,
    has_deferred_ancestor: bool,
    prune_project_slots: bool,
    annotations: &mut PlanMemoryAnnotations,
) {
    match plan {
        PhysicalPlan::ProjectExec { items, input } => {
            // Any graph variable referenced above this ProjectExec must survive
            // out of it; everything else is dead and dropped immediately when an
            // ancestor operator (or values-only stream root) closes slot liveness.
            if prune_project_slots {
                let live_slots: BTreeSet<String> = demand.0.keys().cloned().collect();
                annotations
                    .project_live_slots
                    .insert(plan_ptr(plan), live_slots);
            }
            for item in items {
                expression_demand(&item.expression, &mut demand);
            }
            analyze_demand(input, demand, has_deferred_ancestor, true, annotations);
        }
        PhysicalPlan::AggregateExec {
            group_keys,
            items,
            graph_keys,
            input,
        } => {
            let mut input_demand = Demand::default();
            for key in group_keys {
                if graph_keys.retains_slots()
                    && let ProjectionExpression::Variable { variable } = &key.expression
                {
                    input_demand.propagate_need(variable, demand.0.get(&key.name));
                } else {
                    expression_demand(&key.expression, &mut input_demand);
                }
            }
            for item in items {
                aggregate_demand(item.function, &item.target, &mut input_demand);
            }
            analyze_demand(
                input,
                input_demand,
                has_deferred_ancestor,
                true,
                annotations,
            );
        }
        PhysicalPlan::FilterExec { predicate, input } => {
            predicate_demand(predicate, &mut demand);
            analyze_demand(
                input,
                demand,
                has_deferred_ancestor,
                prune_project_slots,
                annotations,
            );
        }
        PhysicalPlan::SortExec { items, input } => {
            sort_items_demand(items, &mut demand);
            analyze_demand(input, demand, has_deferred_ancestor, true, annotations);
        }
        PhysicalPlan::TopNExec { items, input, .. } => {
            let mut own = Demand::default();
            sort_items_demand(items, &mut own);
            if let Some((early, deferred)) =
                split_late_materialization(input, &demand, &own, has_deferred_ancestor)
            {
                annotations
                    .deferred_hydration
                    .insert(plan_ptr(plan), deferred);
                analyze_demand(input, early, true, true, annotations);
            } else if let PhysicalPlan::ProjectExec {
                items: proj_items,
                input: subplan,
            } = input.as_ref()
                && let Some(split) = split_project_under_limit_or_topn(
                    proj_items,
                    subplan,
                    &demand,
                    items,
                    prune_project_slots,
                    has_deferred_ancestor,
                )
            {
                annotations
                    .project_early_items
                    .insert(plan_ptr(input), split.early_items);
                annotations
                    .project_live_slots
                    .insert(plan_ptr(input), split.inner_live_slots);
                annotations
                    .deferred_hydration
                    .insert(plan_ptr(plan), split.deferred);
                analyze_demand(subplan, split.early_demand, true, true, annotations);
            } else {
                demand.merge(&own);
                analyze_demand(input, demand, has_deferred_ancestor, true, annotations);
            }
        }
        PhysicalPlan::LimitExec { limit, input, .. } => {
            if limit.is_some()
                && let Some((early, deferred)) = split_late_materialization(
                    input,
                    &demand,
                    &Demand::default(),
                    has_deferred_ancestor,
                )
            {
                annotations
                    .deferred_hydration
                    .insert(plan_ptr(plan), deferred);
                analyze_demand(input, early, true, prune_project_slots, annotations);
            } else if limit.is_some()
                && let PhysicalPlan::ProjectExec {
                    items: proj_items,
                    input: subplan,
                } = input.as_ref()
                && let Some(split) = split_project_under_limit_or_topn(
                    proj_items,
                    subplan,
                    &demand,
                    &[],
                    prune_project_slots,
                    has_deferred_ancestor,
                )
            {
                annotations
                    .project_early_items
                    .insert(plan_ptr(input), split.early_items);
                annotations
                    .project_live_slots
                    .insert(plan_ptr(input), split.inner_live_slots);
                annotations
                    .deferred_hydration
                    .insert(plan_ptr(plan), split.deferred);
                analyze_demand(subplan, split.early_demand, true, true, annotations);
            } else {
                analyze_demand(
                    input,
                    demand,
                    has_deferred_ancestor,
                    prune_project_slots,
                    annotations,
                );
            }
        }
        PhysicalPlan::DistinctExec { input } => {
            analyze_demand(input, demand, has_deferred_ancestor, true, annotations);
        }
        PhysicalPlan::UnwindRowsExec {
            expression,
            variable,
            input,
            ..
        } => {
            demand.0.remove(variable);
            expression_demand(expression, &mut demand);
            analyze_demand(input, demand, has_deferred_ancestor, true, annotations);
        }
        PhysicalPlan::GraphMatchExec { program, input } => {
            let (override_proj, input_demand) =
                compute_graph_match_override(program, &demand, has_deferred_ancestor);
            if let Some(ov) = override_proj {
                annotations.graph_match_overrides.insert(plan_ptr(plan), ov);
            }
            if let Some(input) = input {
                analyze_demand(
                    input,
                    input_demand,
                    has_deferred_ancestor,
                    true,
                    annotations,
                );
            }
        }
        PhysicalPlan::AdjacencyExpandExec {
            source_variable,
            rel_variable,
            rel_properties,
            target_variable,
            min_hops,
            max_hops,
            optional,
            input,
            ..
        } => {
            // Target node properties needed by upstream operators.
            if let Some(target_props) = demand.projection(target_variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), target_props);
            }
            // One-hop named relationship properties needed by upstream + own pattern.
            if let Some(rel_var) = rel_variable {
                if *min_hops == 1 && *max_hops == 1 {
                    let mut rel_demand = demand.clone();
                    for prop in rel_properties.keys() {
                        rel_demand.property(rel_var, prop);
                    }
                    if let Some(rel_props) = rel_demand.projection(rel_var) {
                        annotations
                            .rel_property_projections
                            .insert(plan_ptr(plan), rel_props);
                    }
                    if !*optional && rel_var != source_variable {
                        demand.0.remove(rel_var);
                    }
                }
                // Keep any already-bound relationship slot alive across
                // intervening `ProjectExec` pruning so `bound_relationship_id`
                // and NULL constraints stay enforced.
                demand.identity(rel_var);
            }
            if !*optional && target_variable != source_variable {
                demand.0.remove(target_variable);
            }
            // Keep any already-bound target slot alive across intervening
            // `ProjectExec` pruning so `bound_target_id` and NULL constraints
            // stay enforced.
            demand.identity(target_variable);
            demand.identity(source_variable);
            analyze_demand(input, demand, has_deferred_ancestor, true, annotations);
        }
        PhysicalPlan::AdjacencyExistsExec {
            source_variable,
            target_variable,
            input,
            ..
        } => {
            demand.identity(source_variable);
            demand.identity(target_variable);
            analyze_demand(input, demand, has_deferred_ancestor, true, annotations);
        }
        PhysicalPlan::OptionalDegreeExec {
            source_variable,
            alias,
            input,
            ..
        } => {
            demand.0.remove(alias);
            demand.identity(source_variable);
            analyze_demand(input, demand, has_deferred_ancestor, true, annotations);
        }
        PhysicalPlan::NodeColumnLookupExec {
            column,
            variable,
            property,
            node_visibility_predicate,
            input,
            ..
        } => {
            let mut target_demand = demand.clone();
            target_demand.property(variable, property);
            if let Some(pred) = node_visibility_predicate {
                predicate_demand(pred, &mut target_demand);
            }
            if let Some(props) = target_demand.projection(variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
            if let Some(pred) = node_visibility_predicate {
                predicate_demand(pred, &mut demand);
            }
            demand.0.remove(variable);
            demand.whole(column);
            analyze_demand(input, demand, has_deferred_ancestor, true, annotations);
        }
        PhysicalPlan::HashJoinExec {
            left_key,
            right_key,
            left,
            right,
        } => {
            let mut left_demand = demand.clone();
            left_demand.property(&left_key.variable, &left_key.property);
            let mut right_demand = demand;
            right_demand.property(&right_key.variable, &right_key.property);
            analyze_demand(left, left_demand, has_deferred_ancestor, true, annotations);
            analyze_demand(
                right,
                right_demand,
                has_deferred_ancestor,
                true,
                annotations,
            );
        }
        PhysicalPlan::UnionAllExec { left, right } => {
            // Each branch has the same output contract as its parent.
            analyze_demand(
                left,
                demand.clone(),
                has_deferred_ancestor,
                prune_project_slots,
                annotations,
            );
            analyze_demand(
                right,
                demand,
                has_deferred_ancestor,
                prune_project_slots,
                annotations,
            );
        }
        PhysicalPlan::NodeCartesianProductExec { left, right } => {
            analyze_demand(
                left,
                demand.clone(),
                has_deferred_ancestor,
                true,
                annotations,
            );
            analyze_demand(right, demand, has_deferred_ancestor, true, annotations);
        }
        PhysicalPlan::GraphSeedScan {
            variable,
            node_visibility_predicate,
            ..
        } => {
            if let Some(predicate) = node_visibility_predicate {
                predicate_demand(predicate, &mut demand);
            }
            if let Some(mut props) = demand.projection(variable) {
                props.extend(
                    crate::graph_seed::SCORED_PROPERTIES
                        .iter()
                        .map(|property| (*property).to_string()),
                );
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
        }
        PhysicalPlan::VectorIndexScan(scan) => {
            if let Some(predicate) = &scan.node_visibility_predicate {
                predicate_demand(predicate, &mut demand);
            }
            if let Some(props) = demand.projection(&scan.variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
        }
        PhysicalPlan::RelationshipSeededNodeScan { variable, .. } => {
            if let Some(props) = demand.projection(variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
        }
        PhysicalPlan::SeqNodeScan { variable, .. } => {
            if let Some(props) = demand.projection(variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
        }
        PhysicalPlan::IndexNodeSeek {
            variable, property, ..
        }
        | PhysicalPlan::IndexNodeMultiSeek {
            variable, property, ..
        }
        | PhysicalPlan::IndexNodeRangeSeek {
            variable, property, ..
        }
        | PhysicalPlan::IndexNodeTextSeek {
            variable, property, ..
        } => {
            demand.property(variable, property);
            if let Some(props) = demand.projection(variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
        }
        PhysicalPlan::IndexNodeCompositeSeek {
            variable,
            predicates,
            ..
        } => {
            for (prop, _) in predicates {
                demand.property(variable, prop);
            }
            if let Some(props) = demand.projection(variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
        }
        PhysicalPlan::IndexNodeCompositeRangeSeek { variable, seek, .. } => {
            for (prop, _) in &seek.equality_prefix {
                demand.property(variable, prop);
            }
            demand.property(variable, &seek.range_property);
            if let Some(props) = demand.projection(variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
        }
        PhysicalPlan::IndexNodeUnionSeek {
            variable, branches, ..
        } => {
            for branch in branches {
                demand.property(variable, &branch.property);
            }
            if let Some(props) = demand.projection(variable) {
                annotations
                    .node_property_projections
                    .insert(plan_ptr(plan), props);
            }
        }
        _ => {}
    }
}

fn compute_graph_match_override(
    program: &GraphMatchProgram,
    demand: &Demand,
    has_deferred_ancestor: bool,
) -> (Option<GraphMatchProjectionOverride>, Demand) {
    let own = program_demand(program);
    let bound: BTreeSet<String> = program
        .introduced
        .iter()
        .chain(program.imports.iter().map(|import| &import.variable))
        .cloned()
        .collect();
    let mut nodes: BTreeSet<String> = program
        .imports
        .iter()
        .filter(|import| import.kind == GraphEntityKind::Node)
        .map(|import| import.variable.clone())
        .collect();
    let mut relationships = BTreeSet::new();
    for step in &program.steps {
        match step {
            GraphMatchStep::Node(node) => {
                nodes.insert(node.variable.clone());
            }
            GraphMatchStep::Expand {
                relationship,
                target,
                min_hops,
                max_hops,
                ..
            } => {
                if let Some(rel) = relationship
                    && *min_hops == 1
                    && *max_hops == 1
                {
                    relationships.insert(rel.clone());
                }
                nodes.insert(target.variable.clone());
            }
            GraphMatchStep::ShortestPath(_) => {}
        }
    }
    for import in &program.imports {
        relationships.remove(&import.variable);
    }
    let mut total = demand.clone();
    total.merge(&own);

    let override_proj = if has_deferred_ancestor {
        let mut projected_nodes = BTreeMap::new();
        for variable in nodes.iter().filter(|v| bound.contains(*v)) {
            if let Some(props) = total.projection(variable) {
                projected_nodes.insert(variable.clone(), props);
            }
        }
        let mut projected_relationships = BTreeMap::new();
        for variable in relationships.iter().filter(|v| bound.contains(*v)) {
            if let Some(props) = total.projection(variable) {
                projected_relationships.insert(variable.clone(), props);
            }
        }
        if projected_nodes != program.projected_nodes
            || projected_relationships != program.projected_relationships
        {
            Some(GraphMatchProjectionOverride {
                projected_nodes,
                projected_relationships,
            })
        } else {
            None
        }
    } else {
        None
    };

    let mut input_demand = Demand(
        total
            .0
            .iter()
            .filter(|(variable, _)| !bound.contains(*variable))
            .map(|(variable, need)| (variable.clone(), need.clone()))
            .collect(),
    );
    for import in &program.imports {
        match import.kind {
            GraphEntityKind::Node => match total.0.get(&import.variable) {
                Some(Need::Whole) => input_demand.whole(&import.column),
                Some(Need::Properties(props)) => {
                    input_demand.identity(&import.column);
                    for prop in props {
                        input_demand.property(&import.column, prop);
                    }
                }
                None => input_demand.identity(&import.column),
            },
            GraphEntityKind::Relationship => input_demand.whole(&import.column),
        }
    }
    (override_proj, input_demand)
}

fn program_demand(program: &GraphMatchProgram) -> Demand {
    fn node(node: &GraphMatchNode, demand: &mut Demand) {
        demand.identity(&node.variable);
        for property in node.properties.keys() {
            demand.property(&node.variable, property);
        }
    }
    let mut demand = Demand::default();
    for step in &program.steps {
        match step {
            GraphMatchStep::Node(pattern) => node(pattern, &mut demand),
            GraphMatchStep::Expand {
                source,
                relationship,
                properties,
                min_hops,
                max_hops,
                target,
                hop_predicate,
                ..
            } => {
                demand.identity(source);
                let bounded = *min_hops != 1 || *max_hops != 1;
                if bounded {
                    if let Some(hp) = hop_predicate {
                        let mut hop_demand = Demand::default();
                        predicate_demand(hp, &mut hop_demand);
                        if let Some(relationship) = relationship {
                            hop_demand.0.remove(relationship);
                        }
                        demand.merge(&hop_demand);
                    }
                } else {
                    if let Some(relationship) = relationship {
                        demand.identity(relationship);
                        for property in properties.keys() {
                            demand.property(relationship, property);
                        }
                    }
                    if let Some(hp) = hop_predicate {
                        predicate_demand(hp, &mut demand);
                    }
                }
                node(target, &mut demand);
            }
            GraphMatchStep::ShortestPath(step) => {
                demand.identity(&step.source);
                demand.identity(&step.target);
                demand.whole(&step.path);
            }
        }
    }
    if let Some(predicate) = &program.predicate {
        predicate_demand(predicate, &mut demand);
    }
    for branch in &program.seeded_union {
        demand.merge(&program_demand(branch));
    }
    demand
}

fn sort_items_demand(items: &[SortItem], demand: &mut Demand) {
    for item in items {
        match &item.key {
            SortKey::Property { variable, property } => demand.property(variable, property),
            SortKey::Id { variable } => demand.identity(variable),
            SortKey::Expression(expr) => expression_demand(expr, demand),
            SortKey::Column(column) => demand.whole(column),
        }
    }
}

fn aggregate_demand(function: AggregateFunction, target: &AggregateTarget, demand: &mut Demand) {
    match target {
        AggregateTarget::All => {}
        AggregateTarget::Variable(variable) if function == AggregateFunction::Count => {
            demand.identity(variable);
        }
        AggregateTarget::Variable(variable) | AggregateTarget::Column(variable) => {
            demand.whole(variable);
        }
        AggregateTarget::ColumnProperty { column, .. } => demand.whole(column),
        AggregateTarget::Property { variable, property } => demand.property(variable, property),
        AggregateTarget::Ranked {
            document_id, score, ..
        } => {
            demand.whole(document_id);
            demand.whole(score);
        }
        AggregateTarget::Expression(expr) => expression_demand(expr, demand),
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn predicate_demand(predicate: &Predicate, demand: &mut Demand) {
    match predicate {
        Predicate::And(predicates) | Predicate::Or(predicates) => {
            for pred in predicates {
                predicate_demand(pred, demand);
            }
        }
        Predicate::Not(pred) => predicate_demand(pred, demand),
        Predicate::ConstantBool(_) => {}
        Predicate::RelationshipExists { variable, .. } => demand.identity(variable),
        Predicate::BoundRelationshipExists {
            source_variable,
            target_variable,
            ..
        } => {
            demand.identity(source_variable);
            demand.identity(target_variable);
        }
        Predicate::IdEq { variable, .. }
        | Predicate::IdNotEq { variable, .. }
        | Predicate::IdCompare { variable, .. }
        | Predicate::IdIn { variable, .. } => demand.identity(variable),
        Predicate::PropertyEq {
            variable, property, ..
        }
        | Predicate::PropertyNotEq {
            variable, property, ..
        }
        | Predicate::PropertyCompare {
            variable, property, ..
        }
        | Predicate::PropertyListContains {
            variable, property, ..
        }
        | Predicate::PropertyListContainsLower {
            variable, property, ..
        }
        | Predicate::PropertyContains {
            variable, property, ..
        }
        | Predicate::PropertyStartsWith {
            variable, property, ..
        }
        | Predicate::PropertyEndsWith {
            variable, property, ..
        }
        | Predicate::PropertyRegexMatch {
            variable, property, ..
        }
        | Predicate::PropertyIsNull { variable, property }
        | Predicate::PropertyIsNotNull { variable, property }
        | Predicate::PropertyIn {
            variable, property, ..
        } => demand.property(variable, property),
        Predicate::ExpressionEq { expression, value }
        | Predicate::ExpressionNotEq { expression, value } => {
            identity_equality_demand(expression, value, demand);
        }
        Predicate::ExpressionCompare {
            expression, value, ..
        }
        | Predicate::ExpressionContains { expression, value } => {
            expression_demand(expression, demand);
            expression_demand(value, demand);
        }
        Predicate::ExpressionRegexMatch { expression, .. } => {
            expression_demand(expression, demand);
        }
        Predicate::ExpressionIn { expression, values } => {
            if let ProjectionExpression::Variable { variable } = expression
                && !values.iter().any(|value| matches!(value, Value::Map(_)))
            {
                demand.identity(variable);
            } else {
                expression_demand(expression, demand);
            }
        }
    }
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn expression_demand(expression: &ProjectionExpression, demand: &mut Demand) {
    match expression {
        ProjectionExpression::Variable { variable }
        | ProjectionExpression::RelationshipType { variable } => demand.whole(variable),
        ProjectionExpression::Column(column)
        | ProjectionExpression::ColumnProperty { column, .. }
        | ProjectionExpression::ColumnDefaultIfNullOrEq { column, .. }
        | ProjectionExpression::ColumnValueDefaultIfNull { column, .. }
        | ProjectionExpression::ColumnValueCasePropertyNotNullOrEq { column, .. }
        | ProjectionExpression::Path { column, .. } => demand.whole(column),
        ProjectionExpression::CaseColumnSearchRank(rank) => demand.whole(&rank.column),
        ProjectionExpression::Id { variable } | ProjectionExpression::Label { variable, .. } => {
            demand.identity(variable);
        }
        ProjectionExpression::RelationshipEndpoint {
            variable,
            endpoints,
            ..
        } => {
            demand.identity(variable);
            for node in endpoints.iter().flatten() {
                demand.whole(node);
            }
        }
        ProjectionExpression::Property { variable, property }
        | ProjectionExpression::DatePart {
            variable, property, ..
        }
        | ProjectionExpression::DefaultIfNullOrEq {
            variable, property, ..
        }
        | ProjectionExpression::DefaultIfNull {
            variable, property, ..
        }
        | ProjectionExpression::CasePropertyNotNullOrEq {
            variable, property, ..
        }
        | ProjectionExpression::CasePropertyEqualsRank {
            variable, property, ..
        }
        | ProjectionExpression::CaseLowerPropertyDefault {
            variable, property, ..
        } => demand.property(variable, property),
        ProjectionExpression::CaseCoalesceDifferenceFloorZero { variable, terms } => {
            demand.identity(variable);
            for term in terms {
                demand.property(variable, &term.property);
            }
        }
        ProjectionExpression::CaseEntitySearchRank(rank) => {
            demand.property(&rank.variable, &rank.name_property);
            demand.property(&rank.variable, &rank.aliases_property);
        }
        ProjectionExpression::Literal(_) | ProjectionExpression::LocalVariable { .. } => {}
        ProjectionExpression::Pattern(pattern) => {
            for name in pattern.graph_variables.iter().chain(&pattern.columns) {
                demand.whole(name);
            }
            for argument in pattern
                .arguments
                .iter()
                .map(|(_, argument)| argument)
                .chain(pattern.seeds.iter().flat_map(|seeds| &seeds.expressions))
            {
                expression_demand(argument, demand);
            }
        }
        ProjectionExpression::IsNull {
            expression: inner, ..
        } => match inner.as_ref() {
            ProjectionExpression::Variable { variable } => demand.identity(variable),
            other => expression_demand(other, demand),
        },
        ProjectionExpression::Binary { left, op, right } => match op {
            ScalarBinaryOp::Eq | ScalarBinaryOp::NotEq => {
                identity_equality_demand(left, right, demand);
            }
            ScalarBinaryOp::In => {
                identity_in_demand(left, right, demand);
            }
            _ => {
                expression_demand(left, demand);
                expression_demand(right, demand);
            }
        },
        ProjectionExpression::Case {
            operand: Some(operand),
            branches,
            otherwise,
        } if matches!(operand.as_ref(), ProjectionExpression::Variable { .. })
            && branches
                .iter()
                .all(|(condition, _)| is_identity_or_non_map_literal(condition)) =>
        {
            if let ProjectionExpression::Variable { variable } = operand.as_ref() {
                demand.identity(variable);
            }
            for (condition, result) in branches {
                if let ProjectionExpression::Variable { variable } = condition {
                    demand.identity(variable);
                }
                expression_demand(result, demand);
            }
            if let Some(otherwise) = otherwise {
                expression_demand(otherwise, demand);
            }
        }
        ProjectionExpression::Coalesce(_)
        | ProjectionExpression::VectorDistance { .. }
        | ProjectionExpression::JsonValue { .. }
        | ProjectionExpression::JsonString { .. }
        | ProjectionExpression::Left { .. }
        | ProjectionExpression::Lower(_)
        | ProjectionExpression::Case { .. }
        | ProjectionExpression::Not(_)
        | ProjectionExpression::List(_)
        | ProjectionExpression::ListFunction { .. }
        | ProjectionExpression::StringFunction { .. }
        | ProjectionExpression::ListComprehension(_)
        | ProjectionExpression::ListQuantifier(_)
        | ProjectionExpression::ListIndex { .. }
        | ProjectionExpression::ListSlice { .. }
        | ProjectionExpression::Conversion { .. }
        | ProjectionExpression::NumericFunction { .. }
        | ProjectionExpression::Reduce(_)
        | ProjectionExpression::TemporalFunction { .. }
        | ProjectionExpression::PropertyAccess { .. }
        | ProjectionExpression::RelationshipValueEndpoint { .. }
        | ProjectionExpression::MapLiteral(_) => {
            expression.all_children(|child| {
                expression_demand(child, demand);
                true
            });
        }
    }
}

fn is_identity_or_null(expression: &ProjectionExpression) -> bool {
    matches!(
        expression,
        ProjectionExpression::Variable { .. } | ProjectionExpression::Literal(Value::Null)
    )
}

fn is_identity_or_non_map_literal(expression: &ProjectionExpression) -> bool {
    match expression {
        ProjectionExpression::Variable { .. } => true,
        ProjectionExpression::Literal(value) => !matches!(value, Value::Map(_)),
        _ => false,
    }
}

fn identity_equality_demand(
    left: &ProjectionExpression,
    right: &ProjectionExpression,
    demand: &mut Demand,
) {
    match (left, right) {
        (
            ProjectionExpression::Variable { variable: left },
            ProjectionExpression::Variable { variable: right },
        ) => {
            demand.identity(left);
            demand.identity(right);
        }
        (ProjectionExpression::Variable { variable }, ProjectionExpression::Literal(value))
        | (ProjectionExpression::Literal(value), ProjectionExpression::Variable { variable })
            if !matches!(value, Value::Map(_)) =>
        {
            demand.identity(variable);
        }
        _ => {
            expression_demand(left, demand);
            expression_demand(right, demand);
        }
    }
}

fn identity_in_demand(
    left: &ProjectionExpression,
    right: &ProjectionExpression,
    demand: &mut Demand,
) {
    match (left, right) {
        (left, ProjectionExpression::List(elements))
            if is_identity_or_null(left) && elements.iter().all(is_identity_or_non_map_literal) =>
        {
            if let ProjectionExpression::Variable { variable } = left {
                demand.identity(variable);
            }
            for element in elements {
                if let ProjectionExpression::Variable { variable } = element {
                    demand.identity(variable);
                }
            }
        }
        (
            ProjectionExpression::Variable { variable },
            ProjectionExpression::Literal(Value::Null),
        ) => {
            demand.identity(variable);
        }
        (
            ProjectionExpression::Variable { variable },
            ProjectionExpression::Literal(Value::List(values)),
        ) if !values.iter().any(|value| matches!(value, Value::Map(_))) => {
            demand.identity(variable);
        }
        _ => {
            expression_demand(left, demand);
            expression_demand(right, demand);
        }
    }
}

// ---------------------------------------------------------------------------
// Guaranteed ordering analysis for streaming DistinctExec & AggregateExec
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum OrderedKey {
    Column(String),
    Property(String, String),
    Id(String),
}

fn canonical_ordered_key(key: &SortKey) -> Option<OrderedKey> {
    match key {
        SortKey::Column(col) => Some(OrderedKey::Column(col.clone())),
        SortKey::Property { variable, property } => {
            Some(OrderedKey::Property(variable.clone(), property.clone()))
        }
        SortKey::Id { variable } => Some(OrderedKey::Id(variable.clone())),
        SortKey::Expression(ProjectionExpression::Column(col)) => {
            Some(OrderedKey::Column(col.clone()))
        }
        SortKey::Expression(ProjectionExpression::Property { variable, property }) => {
            Some(OrderedKey::Property(variable.clone(), property.clone()))
        }
        SortKey::Expression(ProjectionExpression::Id { variable }) => {
            Some(OrderedKey::Id(variable.clone()))
        }
        SortKey::Expression(_) => None,
    }
}

fn projection_ordered_key(expr: &ProjectionExpression) -> Option<OrderedKey> {
    match expr {
        ProjectionExpression::Column(col) => Some(OrderedKey::Column(col.clone())),
        ProjectionExpression::Property { variable, property } => {
            Some(OrderedKey::Property(variable.clone(), property.clone()))
        }
        ProjectionExpression::Id { variable } => Some(OrderedKey::Id(variable.clone())),
        _ => None,
    }
}

fn unique_projection_names(items: &[Projection]) -> bool {
    let mut names = BTreeSet::new();
    items.iter().all(|item| names.insert(item.name.as_str()))
}

/// Returns the prefix of keys on which `plan`'s output stream is guaranteed to
/// group identical `Value`s contiguously (either ascending or descending).
fn guaranteed_ordering(
    plan: &PhysicalPlan,
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
) -> Vec<OrderedKey> {
    match plan {
        PhysicalPlan::SortExec { items, .. } | PhysicalPlan::TopNExec { items, .. } => {
            let mut keys = Vec::new();
            for item in items {
                let Some(key) = canonical_ordered_key(&item.key) else {
                    break;
                };
                keys.push(key);
            }
            keys
        }
        PhysicalPlan::IndexNodeRangeSeek {
            variable,
            label,
            property,
            ..
        } => {
            if let Some(label_id) = catalog.label_id(label)
                && catalog
                    .property_index_id_with_kind(label_id, property, IndexKind::Range)
                    .is_some()
                && store.supports_ordered_node_range(label_id, property)
            {
                vec![OrderedKey::Property(variable.clone(), property.clone())]
            } else {
                Vec::new()
            }
        }
        PhysicalPlan::NodeProjectionScanExec {
            variable,
            label,
            access: NodeProjectionAccess::PropertyRange { property, .. },
            items,
            ..
        } => {
            let is_ordered = catalog.label_id(label).is_some_and(|label_id| {
                catalog
                    .property_index_id_with_kind(label_id, property, IndexKind::Range)
                    .is_some()
                    && store.supports_ordered_node_range(label_id, property)
            });
            if !is_ordered {
                return Vec::new();
            }
            if items.is_empty() {
                vec![OrderedKey::Property(variable.clone(), property.clone())]
            } else if unique_projection_names(items) {
                items
                    .iter()
                    .find(|item| {
                        matches!(
                            &item.expression,
                            ProjectionExpression::Property { variable: v, property: p }
                                if v == variable && p == property
                        )
                    })
                    .map(|item| vec![OrderedKey::Column(item.name.clone())])
                    .unwrap_or_default()
            } else {
                Vec::new()
            }
        }
        PhysicalPlan::NodeProjectionScanExec {
            variable,
            access: NodeProjectionAccess::CompositeOrdered { seek },
            items,
            ..
        } if seek.equality_prefix.len().checked_add(2) == Some(seek.index_properties.len())
            && unique_projection_names(items) =>
        {
            let mut ordering = Vec::new();
            for prop in &seek.index_properties[seek.equality_prefix.len()..] {
                let key = if items.is_empty() {
                    OrderedKey::Property(variable.clone(), prop.clone())
                } else if let Some(item) = items.iter().find(|item| {
                    matches!(
                        &item.expression,
                        ProjectionExpression::Property { variable: v, property: p }
                            if v == variable && p == prop
                    )
                }) {
                    OrderedKey::Column(item.name.clone())
                } else {
                    break;
                };
                ordering.push(key);
            }
            ordering
        }
        PhysicalPlan::FilterExec { input, .. }
        | PhysicalPlan::LimitExec { input, .. }
        | PhysicalPlan::DistinctExec { input } => guaranteed_ordering(input, catalog, store),
        PhysicalPlan::ProjectExec { items, input } => {
            if !unique_projection_names(items) {
                return Vec::new();
            }
            let input_order = guaranteed_ordering(input, catalog, store);
            let mut output_order = Vec::new();
            for key in input_order {
                // Map input ordering key to a projected column if present.
                if let Some(item) = items
                    .iter()
                    .find(|item| projection_ordered_key(&item.expression).as_ref() == Some(&key))
                {
                    output_order.push(OrderedKey::Column(item.name.clone()));
                } else if matches!(key, OrderedKey::Property(_, _) | OrderedKey::Id(_)) {
                    output_order.push(key);
                } else {
                    break;
                }
            }
            output_order
        }
        _ => Vec::new(),
    }
}

/// Output column names emitted by `plan` when known statically and uniquely.
fn known_output_columns(plan: &PhysicalPlan) -> Option<Vec<String>> {
    match plan {
        PhysicalPlan::ProjectExec { items, .. } if unique_projection_names(items) => {
            Some(items.iter().map(|i| i.name.clone()).collect())
        }
        PhysicalPlan::NodeProjectionScanExec { items, .. }
            if !items.is_empty() && unique_projection_names(items) =>
        {
            Some(items.iter().map(|i| i.name.clone()).collect())
        }
        PhysicalPlan::FilterExec { input, .. }
        | PhysicalPlan::SortExec { input, .. }
        | PhysicalPlan::TopNExec { input, .. }
        | PhysicalPlan::LimitExec { input, .. }
        | PhysicalPlan::DistinctExec { input } => known_output_columns(input),
        _ => None,
    }
}

fn ordering_covers_keys(ordering: &[OrderedKey], required: &[OrderedKey]) -> bool {
    if required.is_empty() || ordering.len() < required.len() {
        return false;
    }
    let req_set: BTreeSet<&OrderedKey> = required.iter().collect();
    if req_set.len() != required.len() {
        return false;
    }
    let prefix: BTreeSet<&OrderedKey> = ordering.iter().take(required.len()).collect();
    prefix == req_set
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn analyze_ordering(
    plan: &PhysicalPlan,
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    annotations: &mut PlanMemoryAnnotations,
) {
    match plan {
        PhysicalPlan::DistinctExec { input } => {
            if let Some(cols) = known_output_columns(input) {
                let required: Vec<OrderedKey> = cols.into_iter().map(OrderedKey::Column).collect();
                let ordering = guaranteed_ordering(input, catalog, store);
                if ordering_covers_keys(&ordering, &required) {
                    annotations.ordered_distinct.insert(plan_ptr(plan));
                }
            }
            analyze_ordering(input, catalog, store, annotations);
        }
        PhysicalPlan::AggregateExec {
            group_keys,
            items,
            graph_keys,
            input,
        } => {
            let bounded_per_group_state = items.iter().all(|item| {
                !item.distinct
                    && item.function != hawdb_plan_cypher::AggregateFunction::Collect
                    && !matches!(
                        item.target,
                        hawdb_plan_cypher::AggregateTarget::Ranked { .. }
                    )
            });
            if !group_keys.is_empty()
                && matches!(graph_keys, GraphGroupKeys::Values)
                && bounded_per_group_state
            {
                let required: Option<Vec<OrderedKey>> = group_keys
                    .iter()
                    .map(|k| projection_ordered_key(&k.expression))
                    .collect();
                if let Some(required) = required {
                    let ordering = guaranteed_ordering(input, catalog, store);
                    if ordering_covers_keys(&ordering, &required) {
                        annotations.ordered_aggregate.insert(plan_ptr(plan));
                    }
                }
            }
            analyze_ordering(input, catalog, store, annotations);
        }
        _ => match plan.children() {
            PlanChildren::None => {}
            PlanChildren::Unary(input) => analyze_ordering(input, catalog, store, annotations),
            PlanChildren::Binary(left, right) => {
                analyze_ordering(left, catalog, store, annotations);
                analyze_ordering(right, catalog, store, annotations);
            }
        },
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod stacksafe_tests {
    use super::*;

    #[test]
    fn deep_filter_analyze_demand_survives_256k_stack() {
        const DEPTH: usize = 500;
        let mut plan = PhysicalPlan::SeqNodeScan {
            variable: "n".into(),
            label: "Item".into(),
        };
        for _ in 0..DEPTH {
            plan = PhysicalPlan::FilterExec {
                predicate: Predicate::PropertyIsNotNull {
                    variable: "n".into(),
                    property: "id".into(),
                },
                input: Box::new(plan),
            };
        }
        let handle = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let mut annotations = PlanMemoryAnnotations::default();
                analyze_demand(&plan, Demand::default(), false, false, &mut annotations);
                assert!(annotations
                    .node_property_projections
                    .contains_key(&plan_ptr(
                        std::iter::successors(Some(&plan), |node| match node {
                            PhysicalPlan::FilterExec { input, .. } => Some(input.as_ref()),
                            _ => None,
                        })
                        .last()
                        .unwrap()
                    )));
                let mut cur = Some(plan);
                while let Some(node) = cur.take() {
                    if let PhysicalPlan::FilterExec { input, .. } = node {
                        cur = Some(*input);
                    }
                }
            })
            .unwrap();
        handle.join().unwrap();
    }
}

#[cfg(test)]
mod identity_demand_tests {
    use super::*;
    use crate::batch::tests::store::ReadFixture;
    use hawdb_plan_cypher::{Aggregation, SortDirection, VectorIndexScan};

    fn var(name: &str) -> ProjectionExpression {
        ProjectionExpression::Variable {
            variable: name.to_string(),
        }
    }

    fn prop(variable: &str, property: &str) -> ProjectionExpression {
        ProjectionExpression::Property {
            variable: variable.to_string(),
            property: property.to_string(),
        }
    }

    #[test]
    fn identity_comparisons_prune_scan_properties_and_preserve_deferred_hydration() {
        let catalog = Catalog::default();
        let store = ReadFixture::default();

        // ProjectExec([a.name]) -> FilterExec(a = b AND a IN [b, NULL]) -> Cartesian(Seq(a), Seq(b))
        let plan = PhysicalPlan::ProjectExec {
            items: vec![Projection {
                expression: prop("a", "name"),
                name: "name".into(),
            }],
            input: Box::new(PhysicalPlan::FilterExec {
                predicate: Predicate::And(vec![
                    Predicate::ExpressionEq {
                        expression: var("a"),
                        value: var("b"),
                    },
                    Predicate::ExpressionEq {
                        expression: ProjectionExpression::Binary {
                            left: Box::new(var("a")),
                            op: ScalarBinaryOp::In,
                            right: Box::new(ProjectionExpression::List(vec![
                                var("b"),
                                ProjectionExpression::Literal(Value::Null),
                            ])),
                        },
                        value: ProjectionExpression::Literal(Value::Bool(true)),
                    },
                ]),
                input: Box::new(PhysicalPlan::NodeCartesianProductExec {
                    left: Box::new(PhysicalPlan::SeqNodeScan {
                        variable: "a".into(),
                        label: "Person".into(),
                    }),
                    right: Box::new(PhysicalPlan::SeqNodeScan {
                        variable: "b".into(),
                        label: "Person".into(),
                    }),
                }),
            }),
        };
        let ann = PlanMemoryAnnotations::analyze(&plan, &catalog, &store, true);
        let PhysicalPlan::ProjectExec { input: filter, .. } = &plan else {
            unreachable!()
        };
        let PhysicalPlan::FilterExec { input: cart, .. } = filter.as_ref() else {
            unreachable!()
        };
        let PhysicalPlan::NodeCartesianProductExec { left, right } = cart.as_ref() else {
            unreachable!()
        };
        assert_eq!(
            ann.node_property_projection(left),
            Some(&BTreeSet::from(["name".to_string()]))
        );
        assert_eq!(ann.node_property_projection(right), Some(&BTreeSet::new()));

        // TopNExec -> ProjectExec([a = b AS same, a.bio AS bio]) -> Cartesian(Seq(a), Seq(b)):
        // `a = b` must not force `a` whole, so `a.bio` stays deferred until post-TopN hydration.
        let topn_plan = PhysicalPlan::TopNExec {
            items: vec![SortItem {
                key: SortKey::Property {
                    variable: "a".into(),
                    property: "rank".into(),
                },
                direction: SortDirection::Desc,
            }],
            offset: 0,
            limit: 5,
            input: Box::new(PhysicalPlan::ProjectExec {
                items: vec![
                    Projection {
                        expression: ProjectionExpression::Binary {
                            left: Box::new(var("a")),
                            op: ScalarBinaryOp::Eq,
                            right: Box::new(var("b")),
                        },
                        name: "same".into(),
                    },
                    Projection {
                        expression: prop("a", "bio"),
                        name: "bio".into(),
                    },
                ],
                input: Box::new(PhysicalPlan::NodeCartesianProductExec {
                    left: Box::new(PhysicalPlan::SeqNodeScan {
                        variable: "a".into(),
                        label: "Person".into(),
                    }),
                    right: Box::new(PhysicalPlan::SeqNodeScan {
                        variable: "b".into(),
                        label: "Person".into(),
                    }),
                }),
            }),
        };
        let topn_ann = PlanMemoryAnnotations::analyze(&topn_plan, &catalog, &store, true);
        let deferred = topn_ann
            .deferred_hydration(&topn_plan)
            .expect("a.bio must be deferred across TopN when `a = b` is identity-only");
        assert_eq!(
            deferred.nodes.get("a"),
            Some(&Some(BTreeSet::from(["bio".to_string()])))
        );
        let PhysicalPlan::TopNExec { input: proj, .. } = &topn_plan else {
            unreachable!()
        };
        let PhysicalPlan::ProjectExec { input: cart, .. } = proj.as_ref() else {
            unreachable!()
        };
        let PhysicalPlan::NodeCartesianProductExec { left, right } = cart.as_ref() else {
            unreachable!()
        };
        assert_eq!(
            topn_ann.node_property_projection(left),
            Some(&BTreeSet::from(["rank".to_string()]))
        );
        assert_eq!(
            topn_ann.node_property_projection(right),
            Some(&BTreeSet::new())
        );
    }

    #[test]
    fn slotted_aggregate_propagates_alias_demand_to_seed_vector_and_lookup_scans() {
        let catalog = Catalog::default();
        let store = ReadFixture::default();

        let count_star = Aggregation {
            function: AggregateFunction::Count,
            target: AggregateTarget::All,
            distinct: false,
            name: "cnt".into(),
        };

        let wrap = |scan: PhysicalPlan, graph_keys: GraphGroupKeys| PhysicalPlan::ProjectExec {
            items: vec![
                Projection {
                    expression: prop("f", "title"),
                    name: "title".into(),
                },
                Projection {
                    expression: ProjectionExpression::Column("cnt".into()),
                    name: "cnt".into(),
                },
            ],
            input: Box::new(PhysicalPlan::AggregateExec {
                group_keys: vec![Projection {
                    expression: var("n"),
                    name: "f".into(),
                }],
                items: vec![count_star.clone()],
                graph_keys,
                input: Box::new(scan),
            }),
        };

        fn extract_scan(plan: &PhysicalPlan) -> &PhysicalPlan {
            let PhysicalPlan::ProjectExec { input: agg, .. } = plan else {
                unreachable!()
            };
            let PhysicalPlan::AggregateExec { input: scan, .. } = agg.as_ref() else {
                unreachable!()
            };
            scan.as_ref()
        }

        // 1. GraphSeedScan under Slots vs Values.
        let seed_scan = || PhysicalPlan::GraphSeedScan {
            query_parameter: "q".into(),
            label: "Doc".into(),
            variable: "n".into(),
            score_column: "score".into(),
            top_k: 8,
            node_visibility_predicate: None,
        };
        let seed_slots = wrap(seed_scan(), GraphGroupKeys::Slots);
        let ann = PlanMemoryAnnotations::analyze(&seed_slots, &catalog, &store, true);
        let props = ann
            .node_property_projection(extract_scan(&seed_slots))
            .expect("GraphSeedScan projected under Slots");
        assert!(props.contains("title"));
        assert!(!props.contains("bio"));
        for scored in crate::graph_seed::SCORED_PROPERTIES {
            assert!(props.contains(*scored));
        }

        let seed_values = wrap(seed_scan(), GraphGroupKeys::Values);
        let ann = PlanMemoryAnnotations::analyze(&seed_values, &catalog, &store, true);
        assert_eq!(
            ann.node_property_projection(extract_scan(&seed_values)),
            None
        );

        // 2. VectorIndexScan under DistinctSlots vs Values.
        let vector_scan = || {
            PhysicalPlan::VectorIndexScan(Box::new(VectorIndexScan {
                metric: Some(hawdb_core::VectorDistance::Cosine),
                index: "docs_vec".into(),
                embedding_parameter: "q".into(),
                candidate_limit: 8,
                top_k: 8,
                variable: "n".into(),
                distance_column: "distance".into(),
                node_visibility_predicate: None,
                mode: hawdb_core::VectorIndexQueryMode::AnnWindow,
                eligible_variable: None,
                max_work: 0,
                input: None,
            }))
        };
        let vec_slots = wrap(vector_scan(), GraphGroupKeys::DistinctSlots);
        let ann = PlanMemoryAnnotations::analyze(&vec_slots, &catalog, &store, true);
        assert_eq!(
            ann.node_property_projection(extract_scan(&vec_slots)),
            Some(&BTreeSet::from(["title".to_string()]))
        );

        let vec_values = wrap(vector_scan(), GraphGroupKeys::Values);
        let ann = PlanMemoryAnnotations::analyze(&vec_values, &catalog, &store, true);
        assert_eq!(
            ann.node_property_projection(extract_scan(&vec_values)),
            None
        );

        // 3. NodeColumnLookupExec under Slots vs Values.
        let lookup_scan = || PhysicalPlan::NodeColumnLookupExec {
            column: "doc_id".into(),
            variable: "n".into(),
            label: "Doc".into(),
            property: "id".into(),
            optional: false,
            node_visibility_predicate: None,
            input: Box::new(PhysicalPlan::SeqNodeScan {
                variable: "seed".into(),
                label: "Seed".into(),
            }),
        };
        let lookup_slots = wrap(lookup_scan(), GraphGroupKeys::Slots);
        let ann = PlanMemoryAnnotations::analyze(&lookup_slots, &catalog, &store, true);
        assert_eq!(
            ann.node_property_projection(extract_scan(&lookup_slots)),
            Some(&BTreeSet::from(["id".to_string(), "title".to_string()]))
        );

        let lookup_values = wrap(lookup_scan(), GraphGroupKeys::Values);
        let ann = PlanMemoryAnnotations::analyze(&lookup_values, &catalog, &store, true);
        assert_eq!(
            ann.node_property_projection(extract_scan(&lookup_values)),
            None
        );

        // 4. Inner ProjectExec live_slots keeps grouped variable `n` alive even
        // when outer only reads `cnt`, and drops dead slot `dead`.
        let live_slots_plan = PhysicalPlan::ProjectExec {
            items: vec![Projection {
                expression: ProjectionExpression::Column("cnt".into()),
                name: "cnt".into(),
            }],
            input: Box::new(PhysicalPlan::AggregateExec {
                group_keys: vec![Projection {
                    expression: var("n"),
                    name: "f".into(),
                }],
                items: vec![count_star],
                graph_keys: GraphGroupKeys::Slots,
                input: Box::new(PhysicalPlan::ProjectExec {
                    items: vec![Projection {
                        expression: ProjectionExpression::Literal(Value::Int(1)),
                        name: "k".into(),
                    }],
                    input: Box::new(PhysicalPlan::NodeCartesianProductExec {
                        left: Box::new(PhysicalPlan::SeqNodeScan {
                            variable: "n".into(),
                            label: "Doc".into(),
                        }),
                        right: Box::new(PhysicalPlan::SeqNodeScan {
                            variable: "dead".into(),
                            label: "Doc".into(),
                        }),
                    }),
                }),
            }),
        };
        let ann = PlanMemoryAnnotations::analyze(&live_slots_plan, &catalog, &store, true);
        let PhysicalPlan::ProjectExec { input: agg, .. } = &live_slots_plan else {
            unreachable!()
        };
        let PhysicalPlan::AggregateExec {
            input: inner_proj, ..
        } = agg.as_ref()
        else {
            unreachable!()
        };
        assert_eq!(
            ann.project_live_slots(inner_proj),
            Some(&BTreeSet::from(["n".to_string()]))
        );
        let PhysicalPlan::ProjectExec { input: cart, .. } = inner_proj.as_ref() else {
            unreachable!()
        };
        let PhysicalPlan::NodeCartesianProductExec { left, right } = cart.as_ref() else {
            unreachable!()
        };
        assert_eq!(ann.node_property_projection(left), Some(&BTreeSet::new()));
        assert_eq!(ann.node_property_projection(right), Some(&BTreeSet::new()));

        // 5. A root AggregateExec retaining graph slots exports those slots to
        // the caller and must NOT prune properties on its input scan.
        for mode in [GraphGroupKeys::Slots, GraphGroupKeys::DistinctSlots] {
            let root_slots = PhysicalPlan::AggregateExec {
                group_keys: vec![Projection {
                    expression: var("n"),
                    name: "f".into(),
                }],
                items: Vec::new(),
                graph_keys: mode,
                input: Box::new(PhysicalPlan::SeqNodeScan {
                    variable: "n".into(),
                    label: "Doc".into(),
                }),
            };
            let ann = PlanMemoryAnnotations::analyze(&root_slots, &catalog, &store, true);
            let PhysicalPlan::AggregateExec { input: scan, .. } = &root_slots else {
                unreachable!()
            };
            assert_eq!(
                ann.node_property_projection(scan),
                None,
                "root {mode:?} must not strip properties from exported graph slots"
            );
        }

        // 6. Predicate::ExpressionIn with non-map constants and Variable = non-map literal
        // keep scan projection minimal, while map constants stay whole.
        let pred_in_non_map = PhysicalPlan::ProjectExec {
            items: vec![Projection {
                expression: prop("n", "title"),
                name: "title".into(),
            }],
            input: Box::new(PhysicalPlan::FilterExec {
                predicate: Predicate::And(vec![
                    Predicate::ExpressionIn {
                        expression: var("n"),
                        values: vec![Value::Int(1), Value::Null],
                    },
                    Predicate::ExpressionEq {
                        expression: var("n"),
                        value: ProjectionExpression::Literal(Value::String("x".into())),
                    },
                ]),
                input: Box::new(PhysicalPlan::SeqNodeScan {
                    variable: "n".into(),
                    label: "Doc".into(),
                }),
            }),
        };
        let ann = PlanMemoryAnnotations::analyze(&pred_in_non_map, &catalog, &store, true);
        let PhysicalPlan::ProjectExec { input: filter, .. } = &pred_in_non_map else {
            unreachable!()
        };
        let PhysicalPlan::FilterExec { input: scan, .. } = filter.as_ref() else {
            unreachable!()
        };
        assert_eq!(
            ann.node_property_projection(scan),
            Some(&BTreeSet::from(["title".to_string()]))
        );

        let pred_in_map = PhysicalPlan::ProjectExec {
            items: vec![Projection {
                expression: prop("n", "title"),
                name: "title".into(),
            }],
            input: Box::new(PhysicalPlan::FilterExec {
                predicate: Predicate::ExpressionIn {
                    expression: var("n"),
                    values: vec![Value::Map(BTreeMap::from([("_id".into(), Value::Int(1))]))],
                },
                input: Box::new(PhysicalPlan::SeqNodeScan {
                    variable: "n".into(),
                    label: "Doc".into(),
                }),
            }),
        };
        let ann = PlanMemoryAnnotations::analyze(&pred_in_map, &catalog, &store, true);
        let PhysicalPlan::ProjectExec { input: filter, .. } = &pred_in_map else {
            unreachable!()
        };
        let PhysicalPlan::FilterExec { input: scan, .. } = filter.as_ref() else {
            unreachable!()
        };
        assert_eq!(ann.node_property_projection(scan), None);
    }

    #[test]
    fn adjacency_expand_preserves_already_bound_target_and_rel_slots_across_project() {
        let catalog = Catalog::default();
        let store = ReadFixture::default();
        let count_star = Aggregation {
            function: AggregateFunction::Count,
            target: AggregateTarget::All,
            distinct: false,
            name: "cnt".into(),
        };

        // 1. Non-optional AdjacencyExpandExec over ProjectExec -> AggregateExec(Slots):
        // already-bound `b` and `r` must survive inner ProjectExec slot pruning
        // so `bound_target_id` / `bound_relationship_id` remain enforced, while
        // `b`'s input scan still drops upstream property `name` (id-only `{}`).
        let non_optional = PhysicalPlan::ProjectExec {
            items: vec![
                Projection {
                    expression: prop("b", "name"),
                    name: "bname".into(),
                },
                Projection {
                    expression: ProjectionExpression::Column("c".into()),
                    name: "c".into(),
                },
            ],
            input: Box::new(PhysicalPlan::AdjacencyExpandExec {
                source_variable: "a".into(),
                source_label: String::new(),
                rel_variable: Some("r".into()),
                rel_type: "LIKES".into(),
                rel_properties: BTreeMap::new(),
                direction: hawdb_core::RelationshipDirection::Outgoing,
                target_variable: "b".into(),
                target_label: String::new(),
                min_hops: 1,
                max_hops: 1,
                optional: false,
                graph_budget: None,
                input: Box::new(PhysicalPlan::ProjectExec {
                    items: vec![Projection {
                        expression: ProjectionExpression::Column("cnt".into()),
                        name: "c".into(),
                    }],
                    input: Box::new(PhysicalPlan::AggregateExec {
                        group_keys: vec![
                            Projection {
                                expression: var("a"),
                                name: "a".into(),
                            },
                            Projection {
                                expression: var("b"),
                                name: "b".into(),
                            },
                            Projection {
                                expression: var("r"),
                                name: "r".into(),
                            },
                        ],
                        items: vec![count_star.clone()],
                        graph_keys: GraphGroupKeys::Slots,
                        input: Box::new(PhysicalPlan::NodeCartesianProductExec {
                            left: Box::new(PhysicalPlan::SeqNodeScan {
                                variable: "a".into(),
                                label: "Person".into(),
                            }),
                            right: Box::new(PhysicalPlan::SeqNodeScan {
                                variable: "b".into(),
                                label: "Person".into(),
                            }),
                        }),
                    }),
                }),
            }),
        };
        let ann = PlanMemoryAnnotations::analyze(&non_optional, &catalog, &store, true);
        let PhysicalPlan::ProjectExec { input: expand, .. } = &non_optional else {
            unreachable!()
        };
        let PhysicalPlan::AdjacencyExpandExec {
            input: inner_proj, ..
        } = expand.as_ref()
        else {
            unreachable!()
        };
        assert_eq!(
            ann.node_property_projection(expand),
            Some(&BTreeSet::from(["name".to_string()]))
        );
        let live_slots = ann
            .project_live_slots(inner_proj)
            .expect("inner ProjectExec should compute live slots");
        assert!(live_slots.contains("a"), "{live_slots:?}");
        assert!(live_slots.contains("b"), "{live_slots:?}");
        assert!(live_slots.contains("r"), "{live_slots:?}");
        let PhysicalPlan::ProjectExec { input: agg, .. } = inner_proj.as_ref() else {
            unreachable!()
        };
        let PhysicalPlan::AggregateExec { input: cart, .. } = agg.as_ref() else {
            unreachable!()
        };
        let PhysicalPlan::NodeCartesianProductExec { right: b_scan, .. } = cart.as_ref() else {
            unreachable!()
        };
        // Non-optional expand re-reads `b` with `name`, so input scan stays id-only `{}`.
        assert_eq!(ann.node_property_projection(b_scan), Some(&BTreeSet::new()));

        // 2. Optional AdjacencyExpandExec where already-bound `b` is NOT referenced
        // above: inner ProjectExec must still keep `b` alive to constrain OPTIONAL MATCH.
        let optional_unreferenced = PhysicalPlan::ProjectExec {
            items: vec![
                Projection {
                    expression: prop("a", "name"),
                    name: "aname".into(),
                },
                Projection {
                    expression: prop("r", "weight"),
                    name: "w".into(),
                },
            ],
            input: Box::new(PhysicalPlan::AdjacencyExpandExec {
                source_variable: "a".into(),
                source_label: String::new(),
                rel_variable: Some("r".into()),
                rel_type: "LIKES".into(),
                rel_properties: BTreeMap::new(),
                direction: hawdb_core::RelationshipDirection::Outgoing,
                target_variable: "b".into(),
                target_label: String::new(),
                min_hops: 1,
                max_hops: 1,
                optional: true,
                graph_budget: None,
                input: Box::new(PhysicalPlan::ProjectExec {
                    items: vec![Projection {
                        expression: ProjectionExpression::Column("cnt".into()),
                        name: "c".into(),
                    }],
                    input: Box::new(PhysicalPlan::AggregateExec {
                        group_keys: vec![
                            Projection {
                                expression: var("a"),
                                name: "a".into(),
                            },
                            Projection {
                                expression: var("b"),
                                name: "b".into(),
                            },
                        ],
                        items: vec![count_star],
                        graph_keys: GraphGroupKeys::Slots,
                        input: Box::new(PhysicalPlan::NodeCartesianProductExec {
                            left: Box::new(PhysicalPlan::SeqNodeScan {
                                variable: "a".into(),
                                label: "Person".into(),
                            }),
                            right: Box::new(PhysicalPlan::SeqNodeScan {
                                variable: "b".into(),
                                label: "Person".into(),
                            }),
                        }),
                    }),
                }),
            }),
        };
        let ann = PlanMemoryAnnotations::analyze(&optional_unreferenced, &catalog, &store, true);
        let PhysicalPlan::ProjectExec { input: expand, .. } = &optional_unreferenced else {
            unreachable!()
        };
        let PhysicalPlan::AdjacencyExpandExec {
            input: inner_proj, ..
        } = expand.as_ref()
        else {
            unreachable!()
        };
        let live_slots = ann
            .project_live_slots(inner_proj)
            .expect("inner ProjectExec should compute live slots");
        assert!(live_slots.contains("a"), "{live_slots:?}");
        assert!(live_slots.contains("b"), "{live_slots:?}");
    }
}

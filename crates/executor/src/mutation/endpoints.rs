// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Unified matched-relationship endpoint resolver for row-sourced mutations.
//!
//! Both `CreateRelationshipsBetweenMatches` (`LOAD CSV` / `UNWIND`) and
//! `MergeRelationshipsBetweenMatches` (`UNWIND`) resolve their matched
//! endpoints through one pass here before the database write guard is taken:
//!
//! 1. Collect every distinct `(Option<LabelId>, sorted property names)` pattern
//!    across rows whose endpoint labels are known in the catalog, including
//!    unlabelled endpoints (`None`, all-labels scan) and property-free
//!    endpoints (`[]`).
//! 2. Resolve each pattern once — through a declared scalar property index on
//!    resident stores when the pattern is labelled and names an indexed
//!    property, or otherwise by one projected scan that decodes only the
//!    pattern's properties.
//! 3. Check per-endpoint bounds and Cartesian fan-out against `MutationLimits`
//!    in commit order before modifying any mutation or copying any id list.
//! 4. Rewrite resolved endpoints to id-led filters (`IdEq` / `IdIn`, flattening
//!    `PropertyFilter::And`), charging only the retained copy growth to the
//!    statement's ledger lease.

use super::staged::property_filter_memory_bytes;
use crate::binding::value_memory_bytes;
use crate::memory::DEFAULT_EXECUTION_BATCH_ROWS;
use crate::pipeline::runtime_checkpoint;
use crate::store::{admit_graph_read, GraphExecutionRead, ScanControl};
use crate::{QueryMemoryClass, QueryMemoryLease, QueryMemoryLedger};
use hawdb_core::{Catalog, HawDBError, LabelId, Result, RuntimeTaskContext, Value};
use hawdb_storage_contracts::mutation::{
    ensure_additional_mutation_limits, remaining_mutation_affected_rows, GraphMutation,
    MutationLimits, PropertyFilter,
};
use hawdb_storage_contracts::read_view::GraphReadAllocator;
use hawdb_storage_contracts::{NodeId, ProjectedNodeRecord};
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;

/// What [`super::StagedMutations::resolve_endpoints`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EndpointResolutionReport {
    /// Distinct `(label, property names)` endpoint patterns.
    pub patterns: usize,
    /// Patterns resolved by one projected scan (single-label or all-labels).
    pub label_scans: usize,
    /// Patterns resolved through a declared scalar property index.
    pub index_lookups: usize,
    /// Node records produced by those scans and lookups.
    pub nodes_visited: usize,
    /// Endpoint filters rewritten to internal-id matches.
    pub rewritten_endpoints: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RelationshipMutationKind {
    Create,
    Merge,
}

struct RelationshipEndpointsRef<'a> {
    kind: RelationshipMutationKind,
    source_label: &'a str,
    source_filter: &'a Option<PropertyFilter>,
    target_label: &'a str,
    target_filter: &'a Option<PropertyFilter>,
}

struct RelationshipEndpointsMut<'a> {
    kind: RelationshipMutationKind,
    source_label: &'a str,
    source_filter: &'a mut Option<PropertyFilter>,
    target_label: &'a str,
    target_filter: &'a mut Option<PropertyFilter>,
    rel_type: &'a str,
    merge_overwrites_match_keys: bool,
    rel_match_properties: Option<&'a BTreeMap<String, Value>>,
}

type PatternKey = (Option<LabelId>, Vec<String>);

enum EndpointClassification {
    /// Non-empty label absent from the catalog: the commit skips the request.
    UnknownLabel,
    /// Filter is known to match zero nodes without scanning (empty `Or`,
    /// equality against `NULL`, or conflicting equalities on the same property).
    Empty,
    /// Property-free or equality-only endpoint on all labels (`None`) or one
    /// known label (`Some(LabelId)`).
    Keyed {
        label_id: Option<LabelId>,
        names: Vec<String>,
        values: Vec<Value>,
    },
    /// Filter contains predicates beyond pure property equalities (or is
    /// already id-led); storage commit resolves it directly.
    Unkeyed,
}

enum ResolvedEndpoint<'a> {
    Empty,
    Keyed(&'a ResolvedNodeIds),
    Unkeyed,
}

#[derive(Debug, Default)]
struct ResolvedNodeIds {
    ids: Vec<NodeId>,
    /// True once more than `limits.max_affected_rows` distinct matching nodes
    /// have been seen for this key, bounding per-key memory during scanning.
    exceeded_limit: bool,
}

impl ResolvedNodeIds {
    /// Records `id`, returning `true` when `exceeded_limit` transitions from
    /// `false` to `true`.
    fn push(
        &mut self,
        id: NodeId,
        max_affected_rows: usize,
        charge: &mut QueryMemoryLease,
    ) -> Result<bool> {
        if self.exceeded_limit {
            return Ok(false);
        }
        if self.ids.len() == max_affected_rows {
            // Confirm distinctness before capping so repeated ids from a store
            // cannot trigger a spurious limit failure.
            self.ids.sort_unstable();
            self.ids.dedup();
            if self.ids.len() == max_affected_rows {
                if self.ids.binary_search(&id).is_err() {
                    self.exceeded_limit = true;
                    return Ok(true);
                }
                return Ok(false);
            }
        }
        if self.ids.len() == self.ids.capacity() {
            charge.grow(
                self.ids
                    .capacity()
                    .max(4)
                    .saturating_mul(size_of::<NodeId>()),
            )?;
        }
        self.ids.push(id);
        Ok(false)
    }

    fn finish(&mut self) {
        self.ids.sort_unstable();
        self.ids.dedup();
    }
}

#[derive(Debug, Default)]
struct EndpointPattern {
    /// Property values used by the staged rows, mapped to matching node ids.
    matches: BTreeMap<Vec<Value>, ResolvedNodeIds>,
}

struct PatternVisit {
    nodes: usize,
    indexed: bool,
}

struct EndpointScanContext<'a> {
    catalog: &'a Catalog,
    store: &'a dyn GraphExecutionRead,
    ledger: &'a QueryMemoryLedger,
    max_affected_rows: usize,
    task_context: Option<&'a RuntimeTaskContext>,
}

struct PatternScanState<'a> {
    names: &'a [String],
    matches: &'a mut BTreeMap<Vec<Value>, ResolvedNodeIds>,
    max_affected_rows: usize,
    total_keys: usize,
    nodes: usize,
    exceeded_keys: usize,
    index_charge: &'a mut QueryMemoryLease,
    task_context: Option<&'a RuntimeTaskContext>,
}

impl PatternScanState<'_> {
    fn consume(&mut self, node: ProjectedNodeRecord) -> Result<ScanControl> {
        self.nodes += 1;
        if self.nodes.is_multiple_of(DEFAULT_EXECUTION_BATCH_ROWS) {
            runtime_checkpoint(self.task_context)?;
        }
        let ProjectedNodeRecord {
            id, mut properties, ..
        } = node;
        let Some(key) = self
            .names
            .iter()
            .map(|name| properties.remove(name))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(ScanControl::Continue);
        };
        if let Some(entry) = self.matches.get_mut(&key)
            && entry.push(id, self.max_affected_rows, self.index_charge)?
        {
            self.exceeded_keys += 1;
            if self.exceeded_keys == self.total_keys {
                return Ok(ScanControl::Stop);
            }
        }
        Ok(ScanControl::Continue)
    }
}

impl EndpointPattern {
    /// Fills `matches` with one index lookup or one projected scan.
    fn resolve(
        &mut self,
        context: &EndpointScanContext<'_>,
        (label_id, names): (Option<LabelId>, &[String]),
        index_charge: &mut QueryMemoryLease,
    ) -> Result<PatternVisit> {
        let required = names.iter().cloned().collect::<BTreeSet<_>>();
        let read_account = context.ledger.account_with_budget_option(
            QueryMemoryClass::ExternalRead,
            "matched endpoint scan",
            context.ledger.budget_bytes(),
            context.ledger.budget_option(),
        );
        let indexed_columns: Vec<usize> = label_id
            .filter(|_| !context.store.is_out_of_core())
            .map(|label| {
                names
                    .iter()
                    .enumerate()
                    .filter_map(|(column, name)| {
                        context
                            .catalog
                            .has_scalar_property_index(label, name)
                            .then_some(column)
                    })
                    .collect()
            })
            .unwrap_or_default();
        let total_keys = self.matches.len();
        let mut state = PatternScanState {
            names,
            matches: &mut self.matches,
            max_affected_rows: context.max_affected_rows,
            total_keys,
            nodes: 0,
            exceeded_keys: 0,
            index_charge,
            task_context: context.task_context,
        };
        let mut indexed = false;
        if let Some(label) = label_id {
            for column in indexed_columns {
                let (leading_values, _leading_charge) = collect_distinct_column_values(
                    state.matches,
                    column,
                    &read_account,
                    context.task_context,
                )?;
                let mut admit =
                    |bytes| admit_graph_read(&read_account, context.task_context, bytes);
                let mut allocator = GraphReadAllocator::new(&mut admit, context.task_context);
                let mut consumer = |node| state.consume(node);
                if context
                    .store
                    .visit_indexed_projected_nodes_by_property_admitted(
                        label,
                        &names[column],
                        &leading_values,
                        &required,
                        &mut allocator,
                        &mut consumer,
                    )?
                    .is_some()
                {
                    indexed = true;
                    break;
                }
            }
        }
        if !indexed {
            let mut admit = |bytes| admit_graph_read(&read_account, context.task_context, bytes);
            let mut allocator = GraphReadAllocator::new(&mut admit, context.task_context);
            let mut consumer = |node| state.consume(node);
            context.store.visit_projected_nodes_admitted(
                label_id,
                &required,
                &mut allocator,
                &mut consumer,
            )?;
        }
        let nodes = state.nodes;
        runtime_checkpoint(context.task_context)?;
        for (index, entry) in self.matches.values_mut().enumerate() {
            if index.is_multiple_of(DEFAULT_EXECUTION_BATCH_ROWS) {
                runtime_checkpoint(context.task_context)?;
            }
            // Commit visits ids in ascending order, as the label scan did.
            entry.finish();
        }
        Ok(PatternVisit { nodes, indexed })
    }
}

fn collect_distinct_column_values(
    matches: &BTreeMap<Vec<Value>, ResolvedNodeIds>,
    column: usize,
    read_account: &crate::QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<(Vec<Value>, QueryMemoryLease)> {
    let mut values = Vec::new();
    let mut charge = read_account.reserve(0)?;
    if column == 0 {
        // BTreeMap keys are sorted, so equal leading values are adjacent.
        for (index, key) in matches.keys().enumerate() {
            if index.is_multiple_of(DEFAULT_EXECUTION_BATCH_ROWS) {
                runtime_checkpoint(task_context)?;
            }
            if values.last() != Some(&key[0]) {
                charge.grow(value_memory_bytes(&key[0]))?;
                values.push(key[0].clone());
            }
        }
    } else {
        let mut seen = BTreeSet::new();
        let mut seen_charge = read_account.reserve(0)?;
        for (index, key) in matches.keys().enumerate() {
            if index.is_multiple_of(DEFAULT_EXECUTION_BATCH_ROWS) {
                runtime_checkpoint(task_context)?;
            }
            if seen.insert(&key[column]) {
                seen_charge.grow(size_of::<&Value>().saturating_mul(3))?;
                charge.grow(value_memory_bytes(&key[column]))?;
                values.push(key[column].clone());
            }
        }
    }
    Ok((values, charge))
}

/// Resolves every matched-relationship endpoint (`CREATE` and `MERGE`) of
/// `mutations` against `(catalog, store)` using `ledger`, retaining copied id
/// growth on `retained_charge`.
pub(super) fn resolve_matched_relationship_endpoints(
    mutations: &mut [GraphMutation],
    catalog: &Catalog,
    store: &dyn GraphExecutionRead,
    limits: MutationLimits,
    ledger: &QueryMemoryLedger,
    retained_charge: &mut QueryMemoryLease,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<EndpointResolutionReport> {
    let mut report = EndpointResolutionReport::default();
    let index_account = ledger.account_with_budget_option(
        QueryMemoryClass::BlockingState,
        "matched endpoint resolution",
        ledger.budget_bytes(),
        ledger.budget_option(),
    );
    let mut index_charge = index_account.reserve(0)?;
    let mut patterns: BTreeMap<PatternKey, EndpointPattern> = BTreeMap::new();
    let mut has_relationship_mutation = false;

    for (index, mutation) in mutations.iter().enumerate() {
        if index.is_multiple_of(DEFAULT_EXECUTION_BATCH_ROWS) {
            runtime_checkpoint(task_context)?;
        }
        let Some(endpoints) = relationship_endpoints(mutation) else {
            continue;
        };
        has_relationship_mutation = true;
        // Storage skips a row naming an unknown label before scanning either
        // endpoint; avoid scanning the peer label or charging memory for it.
        if has_unknown_label(catalog, endpoints.source_label)
            || has_unknown_label(catalog, endpoints.target_label)
        {
            continue;
        }
        for (label, filter) in [
            (endpoints.source_label, endpoints.source_filter),
            (endpoints.target_label, endpoints.target_filter),
        ] {
            let EndpointClassification::Keyed {
                label_id,
                names,
                values,
            } = classify_endpoint(catalog, label, filter)
            else {
                continue;
            };
            let pattern = match patterns.entry((label_id, names)) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    index_charge.grow(pattern_entry_bytes(&entry.key().1))?;
                    entry.insert(EndpointPattern::default())
                }
            };
            if let Entry::Vacant(entry) = pattern.matches.entry(values) {
                index_charge.grow(endpoint_entry_bytes(entry.key()))?;
                entry.insert(ResolvedNodeIds::default());
            }
        }
    }
    if !has_relationship_mutation {
        return Ok(report);
    }

    report.patterns = patterns.len();
    let scan_context = EndpointScanContext {
        catalog,
        store,
        ledger,
        max_affected_rows: limits.max_affected_rows.get(),
        task_context,
    };
    for ((label_id, names), pattern) in &mut patterns {
        runtime_checkpoint(task_context)?;
        let visited = pattern.resolve(&scan_context, (*label_id, names), &mut index_charge)?;
        report.nodes_visited += visited.nodes;
        if visited.indexed {
            report.index_lookups += 1;
        } else {
            report.label_scans += 1;
        }
    }

    // Precheck per-endpoint bounds and Cartesian fan-out in commit order
    // before mutating any row or allocating any per-row id copies.
    let mut affected = 0usize;
    // Lower bound on storage operations staged so far: exact for CREATE (one
    // op per pair) and lower-bounded for MERGE (matching existing edges may
    // emit zero ops while still checking each row's pair count against
    // `max_operations`).
    let mut known_ops = 0usize;
    for (index, mutation) in mutations.iter().enumerate() {
        if index.is_multiple_of(DEFAULT_EXECUTION_BATCH_ROWS) {
            runtime_checkpoint(task_context)?;
        }
        let Some(endpoints) = relationship_endpoints(mutation) else {
            continue;
        };
        if has_unknown_label(catalog, endpoints.source_label)
            || has_unknown_label(catalog, endpoints.target_label)
        {
            continue;
        }
        let source = resolve_endpoint(
            &patterns,
            catalog,
            endpoints.source_label,
            endpoints.source_filter,
        );
        let target = resolve_endpoint(
            &patterns,
            catalog,
            endpoints.target_label,
            endpoints.target_filter,
        );
        let remaining = remaining_mutation_affected_rows(affected, limits)?;
        for endpoint in [&source, &target] {
            if let ResolvedEndpoint::Keyed(resolved) = endpoint
                && (resolved.exceeded_limit || resolved.ids.len() > remaining)
            {
                return Err(HawDBError::Execution(format!(
                    "mutation would exceed max_mutation_affected_rows {remaining}"
                )));
            }
        }
        if let (Some(source_count), Some(target_count)) =
            (endpoint_count(&source), endpoint_count(&target))
        {
            let pairs = source_count.checked_mul(target_count).ok_or_else(|| {
                HawDBError::Execution("mutation Cartesian product overflow".to_string())
            })?;
            ensure_additional_mutation_limits(known_ops, affected, pairs, pairs, limits)?;
            affected += pairs;
            if endpoints.kind == RelationshipMutationKind::Create {
                known_ops += pairs;
            }
        }
    }

    // Upper-bound commit-row tracking used to decide when a row with an empty
    // endpoint can safely collapse its non-empty peer to `&[]` without hiding
    // a `max_mutation_affected_rows` error that unresolved commit would raise.
    // For CREATE each pair adds exactly 1 row. For MERGE a pair matching `k`
    // parallel edges adds `k` rows, bounded by the existing relationship count
    // for that type (plus earlier pending edges if they can collide).
    let mut exact_upper_bound = true;
    let mut max_affected = 0usize;
    let mut pending_created = 0usize;
    let mut can_pending_collide = false;
    let mut merge_key_shape: Option<Vec<String>> = None;

    for (index, mutation) in mutations.iter_mut().enumerate() {
        if index.is_multiple_of(DEFAULT_EXECUTION_BATCH_ROWS) {
            runtime_checkpoint(task_context)?;
        }
        let Some(endpoints) = relationship_endpoints_mut(mutation) else {
            exact_upper_bound = false;
            continue;
        };
        if has_unknown_label(catalog, endpoints.source_label)
            || has_unknown_label(catalog, endpoints.target_label)
        {
            for filter in [endpoints.source_filter, endpoints.target_filter] {
                if !matches!(filter, Some(PropertyFilter::IdIn { values }) if values.is_empty()) {
                    *filter = Some(PropertyFilter::IdIn { values: Vec::new() });
                    report.rewritten_endpoints += 1;
                }
            }
            continue;
        }
        let source = resolve_endpoint(
            &patterns,
            catalog,
            endpoints.source_label,
            endpoints.source_filter,
        );
        let target = resolve_endpoint(
            &patterns,
            catalog,
            endpoints.target_label,
            endpoints.target_filter,
        );
        if matches!(source, ResolvedEndpoint::Unkeyed)
            || matches!(target, ResolvedEndpoint::Unkeyed)
        {
            exact_upper_bound = false;
        }
        let has_empty = [&source, &target]
            .into_iter()
            .any(|endpoint| match endpoint {
                ResolvedEndpoint::Empty => true,
                ResolvedEndpoint::Keyed(resolved) => resolved.ids.is_empty(),
                ResolvedEndpoint::Unkeyed => false,
            });
        let peer_max = endpoint_count(&source)
            .unwrap_or(0)
            .max(endpoint_count(&target).unwrap_or(0));
        let creates_nothing = exact_upper_bound
            && has_empty
            && max_affected.saturating_add(peer_max) <= limits.max_affected_rows.get();
        let pairs = match (endpoint_count(&source), endpoint_count(&target)) {
            (Some(source_count), Some(target_count)) => source_count.saturating_mul(target_count),
            _ => 0,
        };
        for (endpoint, filter) in [
            (source, endpoints.source_filter),
            (target, endpoints.target_filter),
        ] {
            let ids = match endpoint {
                ResolvedEndpoint::Unkeyed => continue,
                ResolvedEndpoint::Empty => &[][..],
                ResolvedEndpoint::Keyed(resolved) => {
                    if creates_nothing {
                        &[][..]
                    } else {
                        resolved.ids.as_slice()
                    }
                }
            };
            rewrite_endpoint(filter, ids, retained_charge)?;
            report.rewritten_endpoints += 1;
        }
        if pairs > 0 {
            match endpoints.kind {
                RelationshipMutationKind::Create => {
                    max_affected = max_affected.saturating_add(pairs);
                    pending_created = pending_created.saturating_add(pairs);
                    can_pending_collide = true;
                }
                RelationshipMutationKind::Merge => {
                    if endpoints.merge_overwrites_match_keys {
                        can_pending_collide = true;
                    }
                    if let Some(props) = endpoints.rel_match_properties {
                        if let Some(shape) = &merge_key_shape {
                            if props.len() != shape.len()
                                || props.keys().zip(shape.iter()).any(|(a, b)| a != b)
                            {
                                can_pending_collide = true;
                            }
                        } else {
                            merge_key_shape = Some(props.keys().cloned().collect());
                        }
                    }
                    let existing = catalog
                        .rel_type_id(endpoints.rel_type)
                        .map_or(0, |rel_type_id| {
                            store.relationship_count_for_type(Some(rel_type_id))
                        });
                    let upper_pool = if can_pending_collide {
                        existing.saturating_add(pending_created)
                    } else {
                        existing
                    };
                    let extra = upper_pool.saturating_sub(1);
                    max_affected = max_affected.saturating_add(pairs).saturating_add(extra);
                    pending_created = pending_created.saturating_add(pairs);
                }
            }
        }
    }

    Ok(report)
}

pub(super) fn resolved_ids(filter: &Option<PropertyFilter>) -> &[Value] {
    let filter = match filter.as_ref().expect("resolved endpoint") {
        PropertyFilter::And(filters) => &filters[0],
        filter => filter,
    };
    match filter {
        PropertyFilter::IdEq { value } => std::slice::from_ref(value),
        PropertyFilter::IdIn { values } => values,
        _ => unreachable!("resolved endpoint ids"),
    }
}

fn has_unknown_label(catalog: &Catalog, label: &str) -> bool {
    !label.is_empty() && catalog.label_id(label).is_none()
}

fn relationship_endpoints(mutation: &GraphMutation) -> Option<RelationshipEndpointsRef<'_>> {
    match mutation {
        GraphMutation::CreateRelationshipsBetweenMatches(request) => {
            Some(RelationshipEndpointsRef {
                kind: RelationshipMutationKind::Create,
                source_label: &request.source_label,
                source_filter: &request.source_filter,
                target_label: &request.target_label,
                target_filter: &request.target_filter,
            })
        }
        GraphMutation::MergeRelationshipsBetweenMatches(request) => {
            Some(RelationshipEndpointsRef {
                kind: RelationshipMutationKind::Merge,
                source_label: &request.source_label,
                source_filter: &request.source_filter,
                target_label: &request.target_label,
                target_filter: &request.target_filter,
            })
        }
        _ => None,
    }
}

fn relationship_endpoints_mut(
    mutation: &mut GraphMutation,
) -> Option<RelationshipEndpointsMut<'_>> {
    match mutation {
        GraphMutation::CreateRelationshipsBetweenMatches(request) => {
            Some(RelationshipEndpointsMut {
                kind: RelationshipMutationKind::Create,
                source_label: &request.source_label,
                source_filter: &mut request.source_filter,
                target_label: &request.target_label,
                target_filter: &mut request.target_filter,
                rel_type: &request.rel_type,
                merge_overwrites_match_keys: false,
                rel_match_properties: None,
            })
        }
        GraphMutation::MergeRelationshipsBetweenMatches(request) => {
            let merge_overwrites_match_keys = !request.on_match_assignments.is_empty()
                || request
                    .on_create_properties
                    .keys()
                    .any(|key| request.rel_match_properties.contains_key(key));
            Some(RelationshipEndpointsMut {
                kind: RelationshipMutationKind::Merge,
                source_label: &request.source_label,
                source_filter: &mut request.source_filter,
                target_label: &request.target_label,
                target_filter: &mut request.target_filter,
                rel_type: &request.rel_type,
                merge_overwrites_match_keys,
                rel_match_properties: Some(&request.rel_match_properties),
            })
        }
        _ => None,
    }
}

fn classify_endpoint(
    catalog: &Catalog,
    label: &str,
    filter: &Option<PropertyFilter>,
) -> EndpointClassification {
    let label_id = if label.is_empty() {
        None
    } else {
        let Some(id) = catalog.label_id(label) else {
            return EndpointClassification::UnknownLabel;
        };
        Some(id)
    };
    match filter {
        None => EndpointClassification::Keyed {
            label_id,
            names: Vec::new(),
            values: Vec::new(),
        },
        Some(PropertyFilter::Or(filters)) if filters.is_empty() => EndpointClassification::Empty,
        Some(PropertyFilter::Eq { property, value }) => {
            if matches!(value, Value::Null) {
                EndpointClassification::Empty
            } else {
                EndpointClassification::Keyed {
                    label_id,
                    names: vec![property.clone()],
                    values: vec![value.clone()],
                }
            }
        }
        Some(PropertyFilter::And(filters)) => classify_conjunction(label_id, filters),
        Some(_) => EndpointClassification::Unkeyed,
    }
}

fn classify_conjunction(
    label_id: Option<LabelId>,
    filters: &[PropertyFilter],
) -> EndpointClassification {
    // Fast path: flat conjunction of non-null property equalities in strictly
    // ascending property order (produced by `property_filter_from_properties`).
    let mut names = Vec::with_capacity(filters.len());
    let mut values = Vec::with_capacity(filters.len());
    let mut fast = true;
    for filter in filters {
        match filter {
            PropertyFilter::Eq { property, value } => {
                if matches!(value, Value::Null) {
                    return EndpointClassification::Empty;
                }
                if names.last().is_some_and(|last: &String| last >= property) {
                    fast = false;
                    break;
                }
                names.push(property.clone());
                values.push(value.clone());
            }
            PropertyFilter::Or(inner) if inner.is_empty() => {
                return EndpointClassification::Empty;
            }
            PropertyFilter::And(_) => {
                fast = false;
                break;
            }
            _ => return EndpointClassification::Unkeyed,
        }
    }
    if fast {
        return EndpointClassification::Keyed {
            label_id,
            names,
            values,
        };
    }

    // General path: flatten nested `And`s, canonicalize property order, and
    // collapse duplicate or conflicting equalities.
    let mut canonical: BTreeMap<&str, &Value> = BTreeMap::new();
    let mut stack: Vec<&PropertyFilter> = filters.iter().rev().collect();
    while let Some(filter) = stack.pop() {
        match filter {
            PropertyFilter::Eq { property, value } => {
                if matches!(value, Value::Null) {
                    return EndpointClassification::Empty;
                }
                if let Some(existing) = canonical.insert(property.as_str(), value)
                    && *existing != *value
                {
                    return EndpointClassification::Empty;
                }
            }
            PropertyFilter::And(inner) => {
                for conjunct in inner.iter().rev() {
                    stack.push(conjunct);
                }
            }
            PropertyFilter::Or(inner) if inner.is_empty() => {
                return EndpointClassification::Empty;
            }
            _ => return EndpointClassification::Unkeyed,
        }
    }
    let (names, values): (Vec<String>, Vec<Value>) = canonical
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value.clone()))
        .unzip();
    EndpointClassification::Keyed {
        label_id,
        names,
        values,
    }
}

fn resolve_endpoint<'a>(
    patterns: &'a BTreeMap<PatternKey, EndpointPattern>,
    catalog: &Catalog,
    label: &str,
    filter: &Option<PropertyFilter>,
) -> ResolvedEndpoint<'a> {
    match classify_endpoint(catalog, label, filter) {
        EndpointClassification::UnknownLabel => {
            unreachable!("unknown-label rows are handled before endpoint lookup")
        }
        EndpointClassification::Empty => ResolvedEndpoint::Empty,
        EndpointClassification::Unkeyed => ResolvedEndpoint::Unkeyed,
        EndpointClassification::Keyed {
            label_id,
            names,
            values,
        } => {
            let resolved = patterns
                .get(&(label_id, names))
                .and_then(|pattern| pattern.matches.get(&values))
                .expect("every keyed endpoint was registered before resolution");
            ResolvedEndpoint::Keyed(resolved)
        }
    }
}

fn endpoint_count(endpoint: &ResolvedEndpoint<'_>) -> Option<usize> {
    match endpoint {
        ResolvedEndpoint::Empty => Some(0),
        ResolvedEndpoint::Keyed(resolved) => Some(resolved.ids.len()),
        ResolvedEndpoint::Unkeyed => None,
    }
}

fn rewrite_endpoint(
    filter: &mut Option<PropertyFilter>,
    ids: &[NodeId],
    retained_charge: &mut QueryMemoryLease,
) -> Result<()> {
    let before = filter.as_ref().map_or(0, property_filter_memory_bytes);
    let after = resolved_filter_memory_bytes(ids.len(), filter.as_ref());
    // Admit copy growth before allocating the new id vector or taking `filter`.
    retained_charge.grow(after.saturating_sub(before))?;
    let resolved = id_led_filter(ids, filter.take());
    debug_assert_eq!(after, property_filter_memory_bytes(&resolved));
    *filter = Some(resolved);
    Ok(())
}

/// `IdIn(ids) AND original`, flattening any nested conjunctions and emitting
/// bare `IdEq` / `IdIn` when `original` has no conjuncts.
fn id_led_filter(ids: &[NodeId], original: Option<PropertyFilter>) -> PropertyFilter {
    let internal = match ids {
        [id] => PropertyFilter::IdEq {
            value: Value::Int(id.0 as i64),
        },
        ids => PropertyFilter::IdIn {
            values: ids.iter().map(|id| Value::Int(id.0 as i64)).collect(),
        },
    };
    let Some(original) = original else {
        return internal;
    };
    let mut filters = vec![internal];
    push_conjuncts(original, &mut filters);
    if filters.len() == 1 {
        filters.pop().expect("internal id filter")
    } else {
        PropertyFilter::And(filters)
    }
}

fn push_conjuncts(filter: PropertyFilter, out: &mut Vec<PropertyFilter>) {
    let mut stack = vec![filter];
    while let Some(current) = stack.pop() {
        match current {
            PropertyFilter::And(mut inner) => {
                for conjunct in inner.drain(..).rev() {
                    stack.push(conjunct);
                }
            }
            other => out.push(other),
        }
    }
}

fn resolved_filter_memory_bytes(ids_len: usize, original: Option<&PropertyFilter>) -> usize {
    let internal_bytes = if ids_len == 1 {
        size_of::<Value>()
    } else {
        ids_len.saturating_mul(size_of::<Value>())
    };
    let Some(original) = original else {
        return internal_bytes;
    };
    let mut leaf_count = 0usize;
    let mut leaves_bytes = 0usize;
    let mut stack = vec![original];
    while let Some(current) = stack.pop() {
        match current {
            PropertyFilter::And(inner) => {
                for conjunct in inner.iter().rev() {
                    stack.push(conjunct);
                }
            }
            other => {
                leaf_count += 1;
                leaves_bytes = leaves_bytes
                    .saturating_add(size_of::<PropertyFilter>())
                    .saturating_add(property_filter_memory_bytes(other));
            }
        }
    }
    if leaf_count == 0 {
        internal_bytes
    } else {
        size_of::<PropertyFilter>()
            .saturating_add(internal_bytes)
            .saturating_add(leaves_bytes)
    }
}

fn pattern_entry_bytes(names: &[String]) -> usize {
    size_of::<(PatternKey, EndpointPattern)>()
        .saturating_mul(3)
        .saturating_add(
            names
                .iter()
                .map(|name| size_of::<String>().saturating_add(name.len()))
                .sum::<usize>(),
        )
}

fn endpoint_entry_bytes(values: &[Value]) -> usize {
    size_of::<(Vec<Value>, ResolvedNodeIds)>()
        .saturating_mul(3)
        .saturating_add(values.iter().map(value_memory_bytes).sum::<usize>())
}

// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Identity-only and zero-allocation comparison helpers for bound graph
//! entities (`NodeRecord` / `RelRecord`) in predicates, scalar equality,
//! simple `CASE`, `IS NULL`, and `IN` (#1401, #1484).

use super::borrowed::{description, ListWork};
use super::{
    Binding, Catalog, HawDBError, NodeRecord, PredicateTruth, ProjectedValue, ProjectionExpression,
    RelRecord, Result, Value,
};
use crate::QueryMemoryAccount;
use std::collections::BTreeMap;

/// A resolved `ProjectionExpression::Variable` without materializing its map.
#[derive(Clone, Copy)]
pub(in crate::expression) enum EntityRef<'a> {
    Node(&'a NodeRecord),
    Relationship(&'a RelRecord),
    Null,
}

impl<'a> EntityRef<'a> {
    pub(in crate::expression) fn resolve(binding: &'a Binding, variable: &str) -> Result<Self> {
        if let Some(node) = binding.nodes.get(variable) {
            return Ok(Self::Node(node));
        }
        if let Some(relationship) = binding.relationships.get(variable) {
            return Ok(Self::Relationship(relationship));
        }
        if binding.values.get(variable) == Some(&Value::Null) {
            return Ok(Self::Null);
        }
        Err(HawDBError::Execution(format!(
            "missing variable '{variable}' during projection"
        )))
    }

    pub(in crate::expression) fn is_null(self) -> bool {
        matches!(self, Self::Null)
    }

    /// Three-valued identity equality between two resolved graph entities.
    ///
    /// Nodes and relationships are distinct entity kinds and never equal, even
    /// when they share an internal numeric id. Any `NULL` operand yields
    /// `PredicateTruth::Unknown`.
    pub(in crate::expression) fn eq_identity(self, other: Self) -> PredicateTruth {
        match (self, other) {
            (Self::Null, _) | (_, Self::Null) => PredicateTruth::Unknown,
            (Self::Node(left), Self::Node(right)) => PredicateTruth::from_bool(left.id == right.id),
            (Self::Relationship(left), Self::Relationship(right)) => {
                PredicateTruth::from_bool(left.id == right.id)
            }
            (Self::Node(_), Self::Relationship(_)) | (Self::Relationship(_), Self::Node(_)) => {
                PredicateTruth::False
            }
        }
    }

    /// Three-valued equality between a resolved graph entity and an evaluated
    /// [`Value`], equivalent to `node_value` / `relationship_value` equality
    /// without allocating a map or cloning properties.
    pub(in crate::expression) fn eq_value(
        self,
        other: &Value,
        catalog: &Catalog,
    ) -> PredicateTruth {
        if matches!(self, Self::Null) || other == &Value::Null {
            return PredicateTruth::Unknown;
        }
        let Value::Map(map) = other else {
            return PredicateTruth::False;
        };
        PredicateTruth::from_bool(match self {
            Self::Node(node) => node_equals_map(node, map, catalog),
            Self::Relationship(relationship) => relationship_equals_map(relationship, map, catalog),
            Self::Null => unreachable!("handled above"),
        })
    }
}

fn node_equals_map(node: &NodeRecord, map: &BTreeMap<String, Value>, catalog: &Catalog) -> bool {
    if map.get("_id") != Some(&Value::Int(node.id.0 as i64)) {
        return false;
    }
    let Some(Value::List(labels)) = map.get("labels") else {
        return false;
    };
    let mut expected_labels = node
        .labels
        .iter()
        .filter_map(|label_id| catalog.label_name(*label_id));
    for actual in labels {
        let Some(expected) = expected_labels.next() else {
            return false;
        };
        if !matches!(actual, Value::String(text) if text == expected) {
            return false;
        }
    }
    if expected_labels.next().is_some() {
        return false;
    }
    let mut expected_len = 2usize;
    for (key, value) in &node.properties {
        if key == "_id" || key == "labels" {
            continue;
        }
        expected_len += 1;
        if map.get(key) != Some(value) {
            return false;
        }
    }
    map.len() == expected_len
}

fn relationship_equals_map(
    relationship: &RelRecord,
    map: &BTreeMap<String, Value>,
    catalog: &Catalog,
) -> bool {
    if map.get("_id") != Some(&Value::Int(relationship.id.0 as i64))
        || map.get("source_id") != Some(&Value::Int(relationship.source.0 as i64))
        || map.get("target_id") != Some(&Value::Int(relationship.target.0 as i64))
    {
        return false;
    }
    match (
        catalog.rel_type_name(relationship.rel_type),
        map.get("type"),
    ) {
        (Some(expected), Some(Value::String(actual))) if actual == expected => {}
        (None, Some(Value::Null)) => {}
        _ => return false,
    }
    let mut expected_len = 4usize;
    for (key, value) in &relationship.properties {
        if matches!(key.as_str(), "_id" | "source_id" | "target_id" | "type") {
            continue;
        }
        expected_len += 1;
        if map.get(key) != Some(value) {
            return false;
        }
    }
    map.len() == expected_len
}

fn is_identity_or_non_map_literal(expression: &ProjectionExpression) -> bool {
    matches!(
        expression,
        ProjectionExpression::Variable { .. }
            | ProjectionExpression::Literal(_)
                if !matches!(expression, ProjectionExpression::Literal(Value::Map(_)))
    )
}

/// Evaluates `left = right` when at least one side is a bound graph variable,
/// returning `Ok(None)` when neither side is a `Variable`.
///
/// Evaluation order matches eager `evaluate(left)?; evaluate(right)?;` so
/// missing-variable and subexpression errors stay identical.
pub(in crate::expression) fn evaluate_entity_equality_truth<'a>(
    left: &'a ProjectionExpression,
    right: &'a ProjectionExpression,
    binding: &'a Binding,
    catalog: &Catalog,
    evaluate: &impl Fn(&'a ProjectionExpression) -> Result<ProjectedValue<'a>>,
) -> Result<Option<PredicateTruth>> {
    match (left, right) {
        (
            ProjectionExpression::Variable { variable: left },
            ProjectionExpression::Variable { variable: right },
        ) => {
            let left = EntityRef::resolve(binding, left)?;
            let right = EntityRef::resolve(binding, right)?;
            Ok(Some(left.eq_identity(right)))
        }
        (
            ProjectionExpression::Variable { variable },
            ProjectionExpression::Literal(Value::Null),
        )
        | (
            ProjectionExpression::Literal(Value::Null),
            ProjectionExpression::Variable { variable },
        ) => {
            let _ = EntityRef::resolve(binding, variable)?;
            Ok(Some(PredicateTruth::Unknown))
        }
        (ProjectionExpression::Variable { variable }, other) => {
            let left = EntityRef::resolve(binding, variable)?;
            let right = evaluate(other)?;
            Ok(Some(left.eq_value(right.as_ref(), catalog)))
        }
        (other, ProjectionExpression::Variable { variable }) => {
            let left = evaluate(other)?;
            let right = EntityRef::resolve(binding, variable)?;
            Ok(Some(right.eq_value(left.as_ref(), catalog)))
        }
        _ => Ok(None),
    }
}

/// Evaluates `left IN right` without materializing bound graph variables,
/// returning `Ok(None)` when the fast path does not apply.
///
/// Preserves openCypher three-valued `IN` semantics (`NULL IN [] => false`,
/// `NULL IN [a] => NULL`, `a IN [a, NULL] => true`, `a IN [b, NULL] => NULL`,
/// node != relationship) and evaluates every element of a row-bound list
/// literal so trailing errors remain observable.
pub(in crate::expression) fn evaluate_entity_in<'a>(
    left: &'a ProjectionExpression,
    right: &'a ProjectionExpression,
    binding: &'a Binding,
    catalog: &Catalog,
    evaluate: &impl Fn(&'a ProjectionExpression) -> Result<ProjectedValue<'a>>,
    account: Option<&QueryMemoryAccount>,
    work: &ListWork,
) -> Result<Option<Value>> {
    match (left, right) {
        (left, ProjectionExpression::List(elements))
            if matches!(left, ProjectionExpression::Variable { .. })
                || (matches!(left, ProjectionExpression::Literal(Value::Null))
                    && elements.iter().all(is_identity_or_non_map_literal)) =>
        {
            let left_entity = match left {
                ProjectionExpression::Variable { variable } => {
                    EntityRef::resolve(binding, variable)?
                }
                ProjectionExpression::Literal(Value::Null) => EntityRef::Null,
                _ => unreachable!("guarded above"),
            };
            let mut matched = false;
            let mut unknown = false;
            for element in elements {
                work.charge(1)?;
                match element {
                    ProjectionExpression::Literal(Value::Null) => {
                        unknown = true;
                    }
                    ProjectionExpression::Variable { variable } => {
                        let right_entity = EntityRef::resolve(binding, variable)?;
                        match left_entity.eq_identity(right_entity) {
                            PredicateTruth::True => matched = true,
                            PredicateTruth::False => {}
                            PredicateTruth::Unknown => unknown = true,
                        }
                    }
                    other => {
                        let value = evaluate(other)?;
                        match left_entity.eq_value(value.as_ref(), catalog) {
                            PredicateTruth::True => matched = true,
                            PredicateTruth::False => {}
                            PredicateTruth::Unknown => unknown = true,
                        }
                    }
                }
            }
            Ok(Some(if matched {
                Value::Bool(true)
            } else if unknown {
                Value::Null
            } else {
                Value::Bool(false)
            }))
        }
        (ProjectionExpression::Variable { variable }, right) => {
            let left_entity = EntityRef::resolve(binding, variable)?;
            let right = evaluate(right)?;
            let values = match right.as_ref() {
                Value::Null => return Ok(Some(Value::Null)),
                Value::List(values) => values,
                value => {
                    return Err(HawDBError::Execution(format!(
                        "IN requires a list on its right side, got {:?}",
                        description(value, account)
                    )))
                }
            };
            work.charge(values.len())?;
            let mut unknown = false;
            for value in values {
                match left_entity.eq_value(value, catalog) {
                    PredicateTruth::True => return Ok(Some(Value::Bool(true))),
                    PredicateTruth::False => {}
                    PredicateTruth::Unknown => unknown = true,
                }
            }
            Ok(Some(if unknown {
                Value::Null
            } else {
                Value::Bool(false)
            }))
        }
        _ => Ok(None),
    }
}

/// Evaluates `Predicate::ExpressionIn { expression, values }` without
/// materializing a bound graph variable.
///
/// Preserves `predicate_in_truth` semantics (including `Unknown` for a `NULL`
/// left operand). When `prepared` holds a compiled hash set that contains maps,
/// returns `Ok(None)` so the caller can reuse the O(1) prepared set; otherwise
/// runs in zero allocations.
pub(in crate::expression) fn evaluate_entity_predicate_in(
    expression: &ProjectionExpression,
    values: &[Value],
    binding: &Binding,
    catalog: &Catalog,
    prepared: Option<(bool, bool)>,
) -> Result<Option<PredicateTruth>> {
    let ProjectionExpression::Variable { variable } = expression else {
        return Ok(None);
    };
    let entity = EntityRef::resolve(binding, variable)?;
    if entity.is_null() {
        return Ok(Some(PredicateTruth::Unknown));
    }
    if let Some((has_null, has_map)) = prepared {
        if has_map {
            return Ok(None);
        }
        return Ok(Some(if has_null {
            PredicateTruth::Unknown
        } else {
            PredicateTruth::False
        }));
    }
    let mut has_null = false;
    for value in values {
        if value == &Value::Null {
            has_null = true;
        } else if matches!(value, Value::Map(_))
            && entity.eq_value(value, catalog) == PredicateTruth::True
        {
            return Ok(Some(PredicateTruth::True));
        }
    }
    Ok(Some(if has_null {
        PredicateTruth::Unknown
    } else {
        PredicateTruth::False
    }))
}

#[cfg(test)]
mod tests {
    use super::super::super::predicate::evaluate_predicate_with_memory;
    use super::super::{evaluate_projection_borrowed, node_value, relationship_value};
    use super::*;
    use crate::batch::tests::store::ReadFixture;
    use crate::observer::NoopExecutionObserver;
    use crate::store::AdjacencyReadMemory;
    use crate::{QueryMemoryClass, QueryMemoryLedger};
    use hawdb_core::{LabelId, RelTypeId};
    use hawdb_plan_cypher::{Predicate, ScalarBinaryOp};
    use hawdb_storage_contracts::{NodeId, RelId};
    use std::collections::BTreeSet;
    use std::num::NonZeroUsize;

    fn test_catalog() -> (Catalog, LabelId, LabelId, RelTypeId) {
        let mut catalog = Catalog::default();
        let person = LabelId(1);
        let extra = LabelId(2);
        let knows = RelTypeId(1);
        catalog.import_label(person, "Person".into());
        catalog.import_label(extra, "VIP".into());
        catalog.import_rel_type(knows, "KNOWS".into());
        (catalog, person, extra, knows)
    }

    fn make_node(id: u64, labels: Vec<LabelId>, properties: BTreeMap<String, Value>) -> NodeRecord {
        NodeRecord {
            id: NodeId(id),
            labels: labels.into_iter().collect::<BTreeSet<_>>(),
            properties,
        }
    }

    fn make_rel(
        id: u64,
        source: u64,
        target: u64,
        rel_type: RelTypeId,
        properties: BTreeMap<String, Value>,
    ) -> RelRecord {
        RelRecord {
            id: RelId(id),
            source: NodeId(source),
            target: NodeId(target),
            rel_type,
            properties,
        }
    }

    fn var(name: &str) -> ProjectionExpression {
        ProjectionExpression::Variable {
            variable: name.to_string(),
        }
    }

    fn bin(
        left: ProjectionExpression,
        op: ScalarBinaryOp,
        right: ProjectionExpression,
    ) -> ProjectionExpression {
        ProjectionExpression::Binary {
            left: Box::new(left),
            op,
            right: Box::new(right),
        }
    }

    fn eval(
        expr: &ProjectionExpression,
        catalog: &Catalog,
        binding: &Binding,
        account: Option<&QueryMemoryAccount>,
    ) -> Result<Value> {
        evaluate_projection_borrowed(expr, catalog, binding, account)
            .map(ProjectedValue::into_owned)
    }

    fn eval_pred(
        predicate: &Predicate,
        catalog: &Catalog,
        binding: &Binding,
        account: Option<&QueryMemoryAccount>,
    ) -> Result<bool> {
        evaluate_predicate_with_memory(
            predicate,
            catalog,
            &ReadFixture::default(),
            binding,
            &NoopExecutionObserver,
            AdjacencyReadMemory {
                budget_bytes: 64 * 1024,
                account,
            },
        )
    }

    #[test]
    fn identity_comparisons_ignore_projected_properties_and_separate_nodes_from_rels() {
        let (catalog, person, _, knows) = test_catalog();
        let mut binding = Binding::values(BTreeMap::new());
        // `a` has wide properties; `a_projected` is the same node id with `{}`.
        binding.nodes.insert(
            "a".into(),
            make_node(
                7,
                vec![person],
                BTreeMap::from([
                    ("name".into(), Value::String("Alice".into())),
                    ("bio".into(), Value::String("x".repeat(4096))),
                ]),
            ),
        );
        binding.nodes.insert(
            "a_projected".into(),
            make_node(7, vec![person], BTreeMap::new()),
        );
        // `twin` has identical properties & labels to `a`, but a different id.
        binding.nodes.insert(
            "twin".into(),
            make_node(
                8,
                vec![person],
                BTreeMap::from([
                    ("name".into(), Value::String("Alice".into())),
                    ("bio".into(), Value::String("x".repeat(4096))),
                ]),
            ),
        );
        // `r` is a relationship sharing numeric id 7 with `a`.
        binding.relationships.insert(
            "r".into(),
            make_rel(
                7,
                7,
                8,
                knows,
                BTreeMap::from([("bio".into(), Value::String("r".repeat(4096)))]),
            ),
        );
        binding.relationships.insert(
            "r_projected".into(),
            make_rel(7, 7, 8, knows, BTreeMap::new()),
        );
        binding
            .relationships
            .insert("r_other".into(), make_rel(9, 7, 8, knows, BTreeMap::new()));

        // A 1-byte budget would immediately refuse any materialized entity map.
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(1).unwrap());
        let account = ledger.account(
            QueryMemoryClass::BlockingState,
            "identity-test",
            NonZeroUsize::new(1).unwrap(),
        );

        // Node = Node (different projections, same id) -> true; twin -> false.
        assert_eq!(
            eval(
                &bin(var("a"), ScalarBinaryOp::Eq, var("a_projected")),
                &catalog,
                &binding,
                Some(&account)
            )
            .unwrap(),
            Value::Bool(true)
        );
        assert_eq!(
            eval(
                &bin(var("a"), ScalarBinaryOp::NotEq, var("a_projected")),
                &catalog,
                &binding,
                Some(&account)
            )
            .unwrap(),
            Value::Bool(false)
        );
        assert_eq!(
            eval(
                &bin(var("a"), ScalarBinaryOp::Eq, var("twin")),
                &catalog,
                &binding,
                Some(&account)
            )
            .unwrap(),
            Value::Bool(false)
        );
        assert_eq!(
            eval(
                &bin(var("a"), ScalarBinaryOp::NotEq, var("twin")),
                &catalog,
                &binding,
                Some(&account)
            )
            .unwrap(),
            Value::Bool(true)
        );

        // Node = Rel with the SAME numeric id 7 must be false (and <> true).
        assert_eq!(
            eval(
                &bin(var("a"), ScalarBinaryOp::Eq, var("r")),
                &catalog,
                &binding,
                Some(&account)
            )
            .unwrap(),
            Value::Bool(false)
        );
        assert_eq!(
            eval(
                &bin(var("a"), ScalarBinaryOp::NotEq, var("r")),
                &catalog,
                &binding,
                Some(&account)
            )
            .unwrap(),
            Value::Bool(true)
        );
        assert!(!eval_pred(
            &Predicate::ExpressionEq {
                expression: var("a"),
                value: var("r"),
            },
            &catalog,
            &binding,
            Some(&account),
        )
        .unwrap());
        assert!(eval_pred(
            &Predicate::ExpressionNotEq {
                expression: var("a"),
                value: var("r"),
            },
            &catalog,
            &binding,
            Some(&account),
        )
        .unwrap());

        // Rel = Rel (same id, different projections) -> true; different id -> false.
        assert_eq!(
            eval(
                &bin(var("r"), ScalarBinaryOp::Eq, var("r_projected")),
                &catalog,
                &binding,
                Some(&account)
            )
            .unwrap(),
            Value::Bool(true)
        );
        assert_eq!(
            eval(
                &bin(var("r"), ScalarBinaryOp::Eq, var("r_other")),
                &catalog,
                &binding,
                Some(&account)
            )
            .unwrap(),
            Value::Bool(false)
        );

        // IN over row-bound list of entities: identity match, node != rel.
        assert_eq!(
            eval(
                &bin(
                    var("a"),
                    ScalarBinaryOp::In,
                    ProjectionExpression::List(vec![var("r"), var("twin"), var("a_projected")]),
                ),
                &catalog,
                &binding,
                Some(&account),
            )
            .unwrap(),
            Value::Bool(true)
        );
        assert_eq!(
            eval(
                &bin(
                    var("a"),
                    ScalarBinaryOp::In,
                    ProjectionExpression::List(vec![var("r"), var("twin")]),
                ),
                &catalog,
                &binding,
                Some(&account),
            )
            .unwrap(),
            Value::Bool(false)
        );
        assert_eq!(
            eval(
                &bin(
                    var("r"),
                    ScalarBinaryOp::In,
                    ProjectionExpression::List(vec![var("a"), var("r_projected")]),
                ),
                &catalog,
                &binding,
                Some(&account),
            )
            .unwrap(),
            Value::Bool(true)
        );

        // Simple CASE and IS NULL also run with zero allocation.
        let case_expr = ProjectionExpression::Case {
            operand: Some(Box::new(var("a"))),
            branches: vec![
                (var("r"), ProjectionExpression::Literal(Value::Int(1))),
                (var("twin"), ProjectionExpression::Literal(Value::Int(2))),
                (
                    var("a_projected"),
                    ProjectionExpression::Literal(Value::Int(3)),
                ),
            ],
            otherwise: Some(Box::new(ProjectionExpression::Literal(Value::Int(4)))),
        };
        assert_eq!(
            eval(&case_expr, &catalog, &binding, Some(&account)).unwrap(),
            Value::Int(3)
        );
        assert_eq!(
            eval(
                &ProjectionExpression::IsNull {
                    expression: Box::new(var("a")),
                    negated: false,
                },
                &catalog,
                &binding,
                Some(&account),
            )
            .unwrap(),
            Value::Bool(false)
        );
        assert_eq!(
            eval(
                &ProjectionExpression::IsNull {
                    expression: Box::new(var("a")),
                    negated: true,
                },
                &catalog,
                &binding,
                Some(&account),
            )
            .unwrap(),
            Value::Bool(true)
        );

        assert_eq!(
            ledger.snapshot().peak_bytes,
            0,
            "identity comparisons must not materialize entity maps"
        );
    }

    #[test]
    fn three_valued_null_logic_and_errors_are_preserved() {
        let (catalog, person, _, _) = test_catalog();
        let mut binding = Binding::values(BTreeMap::from([
            ("null_var".into(), Value::Null),
            ("null_list".into(), Value::Null),
            ("not_a_list".into(), Value::Int(5)),
        ]));
        binding
            .nodes
            .insert("a".into(), make_node(1, vec![person], BTreeMap::new()));
        binding
            .nodes
            .insert("b".into(), make_node(2, vec![person], BTreeMap::new()));

        let lit_null = || ProjectionExpression::Literal(Value::Null);

        // Eq / NotEq with OPTIONAL MATCH NULL and literal NULL -> Value::Null.
        for op in [ScalarBinaryOp::Eq, ScalarBinaryOp::NotEq] {
            for (l, r) in [
                (var("a"), var("null_var")),
                (var("null_var"), var("a")),
                (var("null_var"), var("null_var")),
                (var("a"), lit_null()),
                (lit_null(), var("a")),
            ] {
                assert_eq!(
                    eval(&bin(l, op, r), &catalog, &binding, None).unwrap(),
                    Value::Null
                );
            }
        }
        // In predicate context, NOT (a = null_var) is still Unknown -> false.
        assert!(!eval_pred(
            &Predicate::Not(Box::new(Predicate::ExpressionEq {
                expression: var("a"),
                value: var("null_var"),
            })),
            &catalog,
            &binding,
            None,
        )
        .unwrap());
        assert!(!eval_pred(
            &Predicate::Not(Box::new(Predicate::ExpressionNotEq {
                expression: var("a"),
                value: var("null_var"),
            })),
            &catalog,
            &binding,
            None,
        )
        .unwrap());

        // Three-valued IN: [a, NULL], [NULL, a], [b, NULL], NULL IN [], NULL IN [a].
        assert_eq!(
            eval(
                &bin(
                    var("a"),
                    ScalarBinaryOp::In,
                    ProjectionExpression::List(vec![var("a"), lit_null()]),
                ),
                &catalog,
                &binding,
                None,
            )
            .unwrap(),
            Value::Bool(true)
        );
        assert_eq!(
            eval(
                &bin(
                    var("a"),
                    ScalarBinaryOp::In,
                    ProjectionExpression::List(vec![lit_null(), var("a")]),
                ),
                &catalog,
                &binding,
                None,
            )
            .unwrap(),
            Value::Bool(true)
        );
        assert_eq!(
            eval(
                &bin(
                    var("a"),
                    ScalarBinaryOp::In,
                    ProjectionExpression::List(vec![var("b"), lit_null()]),
                ),
                &catalog,
                &binding,
                None,
            )
            .unwrap(),
            Value::Null
        );
        assert_eq!(
            eval(
                &bin(
                    var("a"),
                    ScalarBinaryOp::In,
                    ProjectionExpression::List(vec![var("b"), var("null_var")]),
                ),
                &catalog,
                &binding,
                None,
            )
            .unwrap(),
            Value::Null
        );
        assert_eq!(
            eval(
                &bin(
                    var("null_var"),
                    ScalarBinaryOp::In,
                    ProjectionExpression::List(Vec::new()),
                ),
                &catalog,
                &binding,
                None,
            )
            .unwrap(),
            Value::Bool(false)
        );
        assert_eq!(
            eval(
                &bin(
                    lit_null(),
                    ScalarBinaryOp::In,
                    ProjectionExpression::List(Vec::new()),
                ),
                &catalog,
                &binding,
                None,
            )
            .unwrap(),
            Value::Bool(false)
        );
        assert_eq!(
            eval(
                &bin(
                    var("null_var"),
                    ScalarBinaryOp::In,
                    ProjectionExpression::List(vec![var("a")]),
                ),
                &catalog,
                &binding,
                None,
            )
            .unwrap(),
            Value::Null
        );
        assert_eq!(
            eval(
                &bin(
                    lit_null(),
                    ScalarBinaryOp::In,
                    ProjectionExpression::List(vec![var("a")]),
                ),
                &catalog,
                &binding,
                None,
            )
            .unwrap(),
            Value::Null
        );
        assert_eq!(
            eval(
                &bin(
                    var("a"),
                    ScalarBinaryOp::In,
                    ProjectionExpression::Column("null_list".into()),
                ),
                &catalog,
                &binding,
                None,
            )
            .unwrap(),
            Value::Null
        );
        assert!(eval(
            &bin(
                var("a"),
                ScalarBinaryOp::In,
                ProjectionExpression::Column("not_a_list".into()),
            ),
            &catalog,
            &binding,
            None,
        )
        .unwrap_err()
        .to_string()
        .contains("IN requires a list"));

        // IS NULL on OPTIONAL MATCH null variable.
        assert_eq!(
            eval(
                &ProjectionExpression::IsNull {
                    expression: Box::new(var("null_var")),
                    negated: false,
                },
                &catalog,
                &binding,
                None,
            )
            .unwrap(),
            Value::Bool(true)
        );
        // Simple CASE: NULL = NULL is Unknown, so it falls through to ELSE.
        assert_eq!(
            eval(
                &ProjectionExpression::Case {
                    operand: Some(Box::new(var("null_var"))),
                    branches: vec![(
                        var("null_var"),
                        ProjectionExpression::Literal(Value::Int(1)),
                    )],
                    otherwise: Some(Box::new(ProjectionExpression::Literal(Value::Int(2)))),
                },
                &catalog,
                &binding,
                None,
            )
            .unwrap(),
            Value::Int(2)
        );

        // Missing variable errors stay observable, even after an earlier match.
        assert!(eval(
            &bin(var("missing"), ScalarBinaryOp::Eq, var("a")),
            &catalog,
            &binding,
            None,
        )
        .unwrap_err()
        .to_string()
        .contains("missing variable 'missing'"));
        assert!(eval(
            &bin(var("null_var"), ScalarBinaryOp::Eq, var("missing")),
            &catalog,
            &binding,
            None,
        )
        .unwrap_err()
        .to_string()
        .contains("missing variable 'missing'"));
        assert!(eval(
            &bin(
                var("a"),
                ScalarBinaryOp::In,
                ProjectionExpression::List(vec![var("a"), var("missing")]),
            ),
            &catalog,
            &binding,
            None,
        )
        .unwrap_err()
        .to_string()
        .contains("missing variable 'missing'"));
        assert!(eval(
            &bin(
                var("a"),
                ScalarBinaryOp::In,
                ProjectionExpression::List(vec![
                    var("a"),
                    bin(
                        ProjectionExpression::Literal(Value::Int(1)),
                        ScalarBinaryOp::Divide,
                        ProjectionExpression::Literal(Value::Int(0)),
                    ),
                ]),
            ),
            &catalog,
            &binding,
            None,
        )
        .is_err());
    }

    #[test]
    fn zero_alloc_map_comparison_matches_materialized_entity_equality_exactly() {
        let (catalog, person, extra, knows) = test_catalog();
        // Include properties colliding with reserved map keys and unknown label/rel ids.
        let node = make_node(
            42,
            vec![person, LabelId(999), extra],
            BTreeMap::from([
                ("name".into(), Value::String("Alice".into())),
                ("bio".into(), Value::String("b".repeat(4096))),
                ("_id".into(), Value::String("shadowed".into())),
                ("labels".into(), Value::Int(123)),
                ("nullable".into(), Value::Null),
            ]),
        );
        let rel = make_rel(
            42,
            10,
            20,
            knows,
            BTreeMap::from([
                ("weight".into(), Value::Int(5)),
                ("type".into(), Value::Int(99)),
                ("source_id".into(), Value::String("shadowed".into())),
            ]),
        );
        let unknown_type_rel = make_rel(43, 10, 20, RelTypeId(999), BTreeMap::new());

        let exact_node_val = node_value(&node, &catalog);
        let exact_rel_val = relationship_value(&rel, &catalog);
        let exact_unknown_rel_val = relationship_value(&unknown_type_rel, &catalog);

        let mut wrong_prop = match &exact_node_val {
            Value::Map(map) => map.clone(),
            _ => unreachable!(),
        };
        wrong_prop.insert("name".into(), Value::String("Bob".into()));
        let mut extra_key = match &exact_node_val {
            Value::Map(map) => map.clone(),
            _ => unreachable!(),
        };
        extra_key.insert("extra".into(), Value::Bool(true));
        let partial_id_only = BTreeMap::from([("_id".into(), Value::Int(42))]);
        let wrong_label_order = BTreeMap::from([
            ("_id".into(), Value::Int(42)),
            (
                "labels".into(),
                Value::List(vec![
                    Value::String("VIP".into()),
                    Value::String("Person".into()),
                ]),
            ),
            ("name".into(), Value::String("Alice".into())),
            ("bio".into(), Value::String("b".repeat(4096))),
            ("nullable".into(), Value::Null),
        ]);

        let candidates = vec![
            Value::Null,
            Value::Int(42),
            exact_node_val.clone(),
            exact_rel_val.clone(),
            exact_unknown_rel_val.clone(),
            Value::Map(wrong_prop),
            Value::Map(extra_key),
            Value::Map(partial_id_only),
            Value::Map(wrong_label_order),
        ];

        for (entity, materialized) in [
            (EntityRef::Node(&node), &exact_node_val),
            (EntityRef::Relationship(&rel), &exact_rel_val),
            (
                EntityRef::Relationship(&unknown_type_rel),
                &exact_unknown_rel_val,
            ),
        ] {
            for candidate in &candidates {
                let expected = if candidate == &Value::Null {
                    PredicateTruth::Unknown
                } else {
                    PredicateTruth::from_bool(materialized == candidate)
                };
                assert_eq!(
                    entity.eq_value(candidate, &catalog),
                    expected,
                    "mismatch for candidate {candidate:?}"
                );
            }
        }

        // `node IN collected_column` must run with zero working-memory allocation.
        let mut binding = Binding::values(BTreeMap::from([
            (
                "friends".into(),
                Value::List(vec![exact_rel_val, Value::Null, exact_node_val]),
            ),
            (
                "fakes".into(),
                Value::List(vec![Value::Map(BTreeMap::from([(
                    "_id".into(),
                    Value::Int(42),
                )]))]),
            ),
        ]));
        binding.nodes.insert("n".into(), node);
        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(1).unwrap());
        let account = ledger.account(
            QueryMemoryClass::BlockingState,
            "in-column-test",
            NonZeroUsize::new(1).unwrap(),
        );
        assert_eq!(
            eval(
                &bin(
                    var("n"),
                    ScalarBinaryOp::In,
                    ProjectionExpression::Column("friends".into()),
                ),
                &catalog,
                &binding,
                Some(&account),
            )
            .unwrap(),
            Value::Bool(true)
        );
        assert_eq!(
            eval(
                &bin(
                    var("n"),
                    ScalarBinaryOp::In,
                    ProjectionExpression::Column("fakes".into()),
                ),
                &catalog,
                &binding,
                Some(&account),
            )
            .unwrap(),
            Value::Bool(false)
        );
        assert_eq!(ledger.snapshot().peak_bytes, 0);
    }

    #[test]
    fn predicate_expression_in_handles_constant_lists_with_zero_allocation() {
        use super::super::super::predicate::PreparedPredicate;

        let (catalog, person, _, knows) = test_catalog();
        let node = make_node(
            42,
            vec![person],
            BTreeMap::from([("name".into(), Value::String("Alice".into()))]),
        );
        let rel = make_rel(42, 1, 2, knows, BTreeMap::new());
        let exact_node_val = node_value(&node, &catalog);
        let exact_rel_val = relationship_value(&rel, &catalog);

        let mut binding = Binding::values(BTreeMap::from([("null_var".into(), Value::Null)]));
        binding.nodes.insert("n".into(), node);
        binding.relationships.insert("r".into(), rel);

        let ledger = QueryMemoryLedger::new(NonZeroUsize::new(1).unwrap());
        let account = ledger.account(
            QueryMemoryClass::BlockingState,
            "pred-in-test",
            NonZeroUsize::new(1).unwrap(),
        );

        // Non-map lists: empty, NULL-only, scalars.
        assert!(!eval_pred(
            &Predicate::ExpressionIn {
                expression: var("n"),
                values: Vec::new(),
            },
            &catalog,
            &binding,
            Some(&account),
        )
        .unwrap());
        // `NOT (n IN [])` is True for a non-null node, Unknown (-> false) for NULL.
        assert!(eval_pred(
            &Predicate::Not(Box::new(Predicate::ExpressionIn {
                expression: var("n"),
                values: Vec::new(),
            })),
            &catalog,
            &binding,
            Some(&account),
        )
        .unwrap());
        assert!(!eval_pred(
            &Predicate::Not(Box::new(Predicate::ExpressionIn {
                expression: var("null_var"),
                values: Vec::new(),
            })),
            &catalog,
            &binding,
            Some(&account),
        )
        .unwrap());
        // `NOT (n IN [null])` is Unknown (-> false); `NOT (n IN [1, 2])` is True.
        assert!(!eval_pred(
            &Predicate::Not(Box::new(Predicate::ExpressionIn {
                expression: var("n"),
                values: vec![Value::Null],
            })),
            &catalog,
            &binding,
            Some(&account),
        )
        .unwrap());
        assert!(eval_pred(
            &Predicate::Not(Box::new(Predicate::ExpressionIn {
                expression: var("n"),
                values: vec![Value::Int(1), Value::Int(2)],
            })),
            &catalog,
            &binding,
            Some(&account),
        )
        .unwrap());

        // Constant list with maps: exact node matches, relationship map does not.
        assert!(eval_pred(
            &Predicate::ExpressionIn {
                expression: var("n"),
                values: vec![Value::Null, exact_rel_val.clone(), exact_node_val.clone()],
            },
            &catalog,
            &binding,
            Some(&account),
        )
        .unwrap());
        assert!(!eval_pred(
            &Predicate::ExpressionIn {
                expression: var("n"),
                values: vec![exact_rel_val.clone()],
            },
            &catalog,
            &binding,
            Some(&account),
        )
        .unwrap());
        assert!(eval_pred(
            &Predicate::ExpressionIn {
                expression: var("r"),
                values: vec![exact_node_val, exact_rel_val],
            },
            &catalog,
            &binding,
            Some(&account),
        )
        .unwrap());

        // Missing variable still errors.
        assert!(eval_pred(
            &Predicate::ExpressionIn {
                expression: var("missing"),
                values: Vec::new(),
            },
            &catalog,
            &binding,
            Some(&account),
        )
        .is_err());

        assert_eq!(ledger.snapshot().peak_bytes, 0);

        // Large non-map list (> PREPARED_IN_SET_THRESHOLD) uses PreparedInSet in O(1)
        // with zero per-row entity allocation.
        let large_scalars = Predicate::ExpressionIn {
            expression: var("n"),
            values: (0..20).map(Value::Int).collect(),
        };
        let prep_ledger = QueryMemoryLedger::new(NonZeroUsize::new(64 * 1024).unwrap());
        let prep_account = prep_ledger.account(
            QueryMemoryClass::BlockingState,
            "prep-in",
            NonZeroUsize::new(64 * 1024).unwrap(),
        );
        let prepared =
            PreparedPredicate::with_memory_account(&large_scalars, &catalog, Some(&prep_account));
        assert_eq!(prepared.compiled_in_set_count(), 1);
        let row_ledger = QueryMemoryLedger::new(NonZeroUsize::new(1).unwrap());
        let row_account = row_ledger.account(
            QueryMemoryClass::BlockingState,
            "row-in",
            NonZeroUsize::new(1).unwrap(),
        );
        assert!(!prepared
            .evaluate_with_context(
                &catalog,
                &ReadFixture::default(),
                &binding,
                &NoopExecutionObserver,
                AdjacencyReadMemory {
                    budget_bytes: 64 * 1024,
                    account: Some(&row_account),
                },
                None,
            )
            .unwrap());
        assert_eq!(row_ledger.snapshot().peak_bytes, 0);
    }
}

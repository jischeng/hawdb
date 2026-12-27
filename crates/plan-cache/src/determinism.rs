// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Cypher determinism checks for plan-cache eligibility and serializable
//! read-dependency qualification.
//!
//! Temporal constructor clock-reading map checks match the forms that
//! constant-fold during planning (`bind_value` and `fold_constant`), plus
//! parameter-bound maps passed directly to `TemporalFunction::Construct(_)`.

use std::collections::BTreeMap;

use hawdb_core::Value;
use hawdb_cypher as cypher;

pub fn match_is_deterministic(
    patterns: &[cypher::MatchPattern],
    predicate: Option<&cypher::PredicateExpression>,
) -> bool {
    match_is_deterministic_with_params(patterns, predicate, &BTreeMap::new())
}

pub fn match_is_deterministic_with_params(
    patterns: &[cypher::MatchPattern],
    predicate: Option<&cypher::PredicateExpression>,
    parameters: &BTreeMap<String, Value>,
) -> bool {
    patterns.iter().all(|pattern| {
        pattern
            .first
            .properties
            .values()
            .all(|value| value_is_deterministic_with_params(value, parameters))
            && pattern.steps.iter().all(|step| {
                step.relationship
                    .properties
                    .values()
                    .chain(step.target.properties.values())
                    .all(|value| value_is_deterministic_with_params(value, parameters))
                    && step
                        .relationship
                        .predicate
                        .as_ref()
                        .is_none_or(|predicate| {
                            predicate_is_deterministic(&predicate.kind, parameters)
                        })
            })
    }) && predicate.is_none_or(|predicate| predicate_is_deterministic(&predicate.kind, parameters))
}

pub fn projection_is_deterministic(projection: &cypher::ProjectionClause) -> bool {
    projection_is_deterministic_with_params(projection, &BTreeMap::new())
}

pub fn projection_is_deterministic_with_params(
    projection: &cypher::ProjectionClause,
    parameters: &BTreeMap<String, Value>,
) -> bool {
    projection
        .items
        .iter()
        .all(|item| return_is_deterministic(&item.expression, parameters))
        && projection
            .order_by
            .iter()
            .all(|item| match &item.expression {
                cypher::OrderExpression::Value(value) => {
                    scalar_is_deterministic_with_params(value, parameters)
                }
                cypher::OrderExpression::Projection(expression) => {
                    return_is_deterministic(expression, parameters)
                }
                cypher::OrderExpression::Property { .. }
                | cypher::OrderExpression::Id { .. }
                | cypher::OrderExpression::Column(_) => true,
            })
        && projection
            .predicate
            .as_ref()
            .is_none_or(|predicate| predicate_is_deterministic(&predicate.kind, parameters))
        && projection
            .offset
            .iter()
            .chain(projection.limit.iter())
            .all(|value| value_is_deterministic_with_params(value, parameters))
}

pub fn graph_options_are_deterministic(options: &cypher::GraphAlgorithmOptions) -> bool {
    graph_options_are_deterministic_with_params(options, &BTreeMap::new())
}

pub fn graph_options_are_deterministic_with_params(
    options: &cypher::GraphAlgorithmOptions,
    parameters: &BTreeMap<String, Value>,
) -> bool {
    [
        &options.damping,
        &options.max_iterations,
        &options.max_phases,
        &options.max_levels,
        &options.tolerance,
        &options.normalize_initial,
        &options.resolution,
    ]
    .into_iter()
    .flatten()
    .all(|value| value_is_deterministic_with_params(value, parameters))
}

pub fn value_is_deterministic(value: &cypher::ValueExpression) -> bool {
    value_is_deterministic_with_params(value, &BTreeMap::new())
}

pub fn value_is_deterministic_with_params(
    value: &cypher::ValueExpression,
    parameters: &BTreeMap<String, Value>,
) -> bool {
    match &value.kind {
        cypher::ValueExpressionKind::CurrentTimestamp => false,
        cypher::ValueExpressionKind::List(values) => values
            .iter()
            .all(|value| value_is_deterministic_with_params(value, parameters)),
        cypher::ValueExpressionKind::Timestamp(value)
        | cypher::ValueExpressionKind::Conversion {
            argument: value, ..
        } => value_is_deterministic_with_params(value, parameters),
        // `date()`, `datetime()`, ... read the statement clock, and so does a
        // constructor whose map argument has only `timezone` (ignoring NULL
        // entries). Both are bound while planning.
        cypher::ValueExpressionKind::Temporal {
            function,
            arguments,
        } => {
            !function.reads_clock(arguments.len())
                && !(matches!(function, hawdb_core::TemporalFunction::Construct(_))
                    && arguments
                        .iter()
                        .any(|argument| value_is_clock_reading_map(argument, parameters)))
                && arguments
                    .iter()
                    .all(|argument| value_is_deterministic_with_params(argument, parameters))
        }
        cypher::ValueExpressionKind::Map(entries) => entries
            .values()
            .all(|value| value_is_deterministic_with_params(value, parameters)),
        cypher::ValueExpressionKind::BindingIndex { .. }
        | cypher::ValueExpressionKind::Literal(_)
        | cypher::ValueExpressionKind::Parameter(_)
        | cypher::ValueExpressionKind::Binding(_)
        | cypher::ValueExpressionKind::BindingProperty { .. } => true,
    }
}

fn value_is_clock_reading_map(
    value: &cypher::ValueExpression,
    parameters: &BTreeMap<String, Value>,
) -> bool {
    match &value.kind {
        cypher::ValueExpressionKind::Map(entries) => entries.iter().all(|(key, entry)| {
            hawdb_core::temporal::is_timezone_key(key) || value_may_bind_to_null(entry, parameters)
        }),
        cypher::ValueExpressionKind::Literal(value) => {
            hawdb_core::temporal::is_clock_reading_map(value)
        }
        cypher::ValueExpressionKind::Parameter(name) => parameters
            .get(name)
            .is_some_and(hawdb_core::temporal::is_clock_reading_map),
        _ => false,
    }
}

fn value_may_bind_to_null(
    value: &cypher::ValueExpression,
    parameters: &BTreeMap<String, Value>,
) -> bool {
    match &value.kind {
        cypher::ValueExpressionKind::Literal(value) => matches!(value, Value::Null),
        cypher::ValueExpressionKind::Parameter(name) => {
            matches!(parameters.get(name), Some(Value::Null))
        }
        cypher::ValueExpressionKind::Conversion { .. } => true,
        cypher::ValueExpressionKind::Temporal { arguments, .. } => arguments
            .iter()
            .any(|argument| value_may_bind_to_null(argument, parameters)),
        _ => false,
    }
}

fn scalar_is_clock_reading_map(
    expression: &cypher::ScalarExpression,
    parameters: &BTreeMap<String, Value>,
) -> bool {
    match &expression.kind {
        cypher::ScalarExpressionKind::Value(value) => value_is_clock_reading_map(value, parameters),
        cypher::ScalarExpressionKind::MapLiteral(entries) => entries.iter().all(|(key, entry)| {
            hawdb_core::temporal::is_timezone_key(key) || scalar_may_bind_to_null(entry, parameters)
        }),
        _ => false,
    }
}

fn scalar_may_bind_to_null(
    expression: &cypher::ScalarExpression,
    parameters: &BTreeMap<String, Value>,
) -> bool {
    match &expression.kind {
        cypher::ScalarExpressionKind::Value(value) => value_may_bind_to_null(value, parameters),
        cypher::ScalarExpressionKind::TemporalFunction { arguments, .. } => arguments
            .iter()
            .any(|argument| scalar_may_bind_to_null(argument, parameters)),
        cypher::ScalarExpressionKind::PropertyAccess { expression, key } => {
            matches!(
                &expression.kind,
                cypher::ScalarExpressionKind::TemporalFunction {
                    function:
                        hawdb_core::TemporalFunction::DateBounds
                        | hawdb_core::TemporalFunction::DateTimeBounds,
                    arguments,
                } if !matches!(key.as_str(), "start" | "end" | "precision")
                    || arguments
                        .iter()
                        .any(|argument| scalar_may_bind_to_null(argument, parameters))
            )
        }
        _ => false,
    }
}

pub fn scalar_is_deterministic(expression: &cypher::ScalarExpression) -> bool {
    scalar_is_deterministic_with_params(expression, &BTreeMap::new())
}

pub fn scalar_is_deterministic_with_params(
    expression: &cypher::ScalarExpression,
    parameters: &BTreeMap<String, Value>,
) -> bool {
    use cypher::ScalarExpressionKind as Scalar;
    let values_are_deterministic = match &expression.kind {
        Scalar::Value(value) => value_is_deterministic_with_params(value, parameters),
        Scalar::JsonValue { path, .. } | Scalar::JsonString { path, .. } => {
            value_is_deterministic_with_params(path, parameters)
        }
        Scalar::Left { length, .. } => value_is_deterministic_with_params(length, parameters),
        Scalar::DefaultIfNullOrEq { empty, default, .. } => {
            value_is_deterministic_with_params(empty, parameters)
                && value_is_deterministic_with_params(default, parameters)
        }
        Scalar::DefaultIfNull { default, .. }
        | Scalar::CaseLowerPropertyDefault { default, .. } => {
            value_is_deterministic_with_params(default, parameters)
        }
        Scalar::CasePropertyNotNullOrEq {
            empty,
            non_empty,
            null_or_empty,
            ..
        } => [empty, non_empty, null_or_empty]
            .into_iter()
            .all(|value| value_is_deterministic_with_params(value, parameters)),
        Scalar::CasePropertyEqualsRank {
            branches, default, ..
        } => branches
            .iter()
            .flat_map(|(condition, result)| [condition, result])
            .chain([default])
            .all(|value| value_is_deterministic_with_params(value, parameters)),
        Scalar::CaseCoalesceDifferenceFloorZero { terms, .. } => terms
            .iter()
            .all(|term| value_is_deterministic_with_params(&term.default, parameters)),
        Scalar::PatternPredicate(pattern) | Scalar::PatternComprehension { pattern, .. } => {
            match_is_deterministic_with_params(
                std::slice::from_ref(pattern.as_ref()),
                None,
                parameters,
            )
        }
        Scalar::Variable(_)
        | Scalar::Property { .. }
        | Scalar::Id(_)
        | Scalar::RelationshipType(_)
        | Scalar::Label { .. }
        | Scalar::Coalesce(_)
        | Scalar::Lower(_)
        | Scalar::DatePart { .. }
        | Scalar::Case { .. }
        | Scalar::VectorDistance { .. }
        | Scalar::Binary { .. }
        | Scalar::Not(_)
        | Scalar::IsNull { .. }
        | Scalar::ListFunction { .. }
        | Scalar::StringFunction { .. }
        | Scalar::ListComprehension { .. }
        | Scalar::ListQuantifier { .. }
        | Scalar::List(_)
        | Scalar::ListIndex { .. }
        | Scalar::Conversion { .. }
        | Scalar::NumericFunction { .. }
        | Scalar::Reduce { .. }
        | Scalar::RelationshipEndpoint { .. }
        | Scalar::ListSlice { .. }
        | Scalar::Path(_)
        | Scalar::PropertyAccess { .. }
        | Scalar::MapLiteral(_) => true,
        // A clock read (`date()`) differs between executions; a constructor
        // whose map argument has only `timezone` (ignoring NULL entries) reads
        // the clock at run time.
        Scalar::TemporalFunction {
            function,
            arguments,
        } => {
            !function.reads_clock(arguments.len())
                && !(matches!(function, hawdb_core::TemporalFunction::Construct(_))
                    && arguments
                        .iter()
                        .any(|argument| scalar_is_clock_reading_map(argument, parameters)))
        }
    };
    values_are_deterministic
        && expression
            .kind
            .all_children(|child| scalar_is_deterministic_with_params(child, parameters))
}

fn return_is_deterministic(
    expression: &cypher::ReturnExpression,
    parameters: &BTreeMap<String, Value>,
) -> bool {
    match &expression.kind {
        cypher::ReturnExpressionKind::Value(value) => {
            scalar_is_deterministic_with_params(value, parameters)
        }
        cypher::ReturnExpressionKind::Aggregate(cypher::AggregateExpression::Expression {
            argument,
            ..
        }) => return_is_deterministic(argument, parameters),
        cypher::ReturnExpressionKind::Aggregate(cypher::AggregateExpression::CollectTop {
            limit,
            ..
        }) => value_is_deterministic_with_params(limit, parameters),
        cypher::ReturnExpressionKind::Aggregate(_) | cypher::ReturnExpressionKind::Path(_) => true,
        other => other.all_children(|child| return_is_deterministic(child, parameters)),
    }
}

fn predicate_is_deterministic(
    predicate: &cypher::PropertyPredicate,
    parameters: &BTreeMap<String, Value>,
) -> bool {
    use cypher::PropertyPredicate as Predicate;
    match predicate {
        Predicate::And(values) | Predicate::Or(values) => values
            .iter()
            .all(|value| predicate_is_deterministic(value, parameters)),
        Predicate::Not(value) => predicate_is_deterministic(value, parameters),
        Predicate::IdEq { value, .. }
        | Predicate::IdNotEq { value, .. }
        | Predicate::IdCompare { value, .. }
        | Predicate::Eq { value, .. }
        | Predicate::NotEq { value, .. }
        | Predicate::Compare { value, .. }
        | Predicate::ListContains { value, .. }
        | Predicate::ListContainsLower { value, .. }
        | Predicate::Contains { value, .. }
        | Predicate::StartsWith { value, .. }
        | Predicate::EndsWith { value, .. }
        | Predicate::RegexMatch { pattern: value, .. }
        | Predicate::ParameterEq { right: value, .. }
        | Predicate::ParameterNotEq { right: value, .. }
        | Predicate::IdIn { values: value, .. }
        | Predicate::In { values: value, .. } => {
            value_is_deterministic_with_params(value, parameters)
        }
        Predicate::ExpressionIn { expression, values } => {
            scalar_is_deterministic_with_params(expression, parameters)
                && value_is_deterministic_with_params(values, parameters)
        }
        Predicate::ExpressionEq { expression, value }
        | Predicate::ExpressionNotEq { expression, value }
        | Predicate::ExpressionCompare {
            expression, value, ..
        }
        | Predicate::ExpressionContains { expression, value } => {
            scalar_is_deterministic_with_params(expression, parameters)
                && scalar_is_deterministic_with_params(value, parameters)
        }
        Predicate::ExpressionRegexMatch {
            expression,
            pattern,
        } => {
            scalar_is_deterministic_with_params(expression, parameters)
                && value_is_deterministic_with_params(pattern, parameters)
        }
        Predicate::RelationshipExists { .. }
        | Predicate::BoundRelationshipExists { .. }
        | Predicate::IsNull { .. }
        | Predicate::IsNotNull { .. }
        | Predicate::ParameterIsNull { .. }
        | Predicate::ParameterIsNotNull { .. } => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(entries: &[(&str, Value)]) -> BTreeMap<String, Value> {
        entries
            .iter()
            .map(|(name, value)| ((*name).to_string(), value.clone()))
            .collect()
    }

    fn map(entries: &[(&str, Value)]) -> Value {
        Value::Map(
            entries
                .iter()
                .map(|(key, value)| ((*key).to_string(), value.clone()))
                .collect(),
        )
    }

    fn pipeline_is_deterministic_with_params(
        query: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> bool {
        let pipeline = cypher::parse_pipeline(query).unwrap_or_else(|e| panic!("{query}: {e}"));
        pipeline.clauses.iter().all(|clause| match &clause.kind {
            cypher::ClauseKind::Match {
                patterns,
                predicate,
                ..
            } => match_is_deterministic_with_params(patterns, predicate.as_ref(), parameters),
            cypher::ClauseKind::With(projection) | cypher::ClauseKind::Return(projection) => {
                projection_is_deterministic_with_params(projection, parameters)
            }
            cypher::ClauseKind::Call { procedure, .. } => match &procedure.kind {
                cypher::ProcedureCallKind::GraphAlgorithm { options, .. } => {
                    graph_options_are_deterministic_with_params(options, parameters)
                }
                _ => false,
            },
            _ => false,
        })
    }

    #[test]
    fn nested_aggregate_return_expressions_check_leaf_determinism() {
        let empty = BTreeMap::new();
        for query in [
            "MATCH (n:Item) RETURN COALESCE(MAX(n.ts), datetime()) AS latest",
            "MATCH (n:Item) RETURN CASE WHEN MAX(n.ts) IS NOT NULL THEN MAX(n.ts) ELSE datetime() END AS latest",
            "MATCH (n:Item) RETURN [COUNT(n), datetime()] AS pair",
        ] {
            let pipeline = cypher::parse_pipeline(query).unwrap();
            let cypher::ClauseKind::Return(projection) = &pipeline.clauses.last().unwrap().kind
            else {
                panic!("expected RETURN");
            };
            assert!(
                !return_is_deterministic(&projection.items[0].expression, &empty),
                "expected non-deterministic: {query}"
            );
        }
        for query in [
            "MATCH (n:Item) RETURN COALESCE(MAX(n.ts), 0) AS latest",
            "MATCH (n:Item) RETURN CASE WHEN MAX(n.ts) IS NOT NULL THEN MAX(n.ts) ELSE n.created_at END AS latest",
            "MATCH (n:Item) RETURN lower(MAX(n.name)) AS name",
            "MATCH (n:Item) RETURN [COUNT(n), MAX(n.score)] AS pair",
        ] {
            let pipeline = cypher::parse_pipeline(query).unwrap();
            let cypher::ClauseKind::Return(projection) = &pipeline.clauses.last().unwrap().kind
            else {
                panic!("expected RETURN");
            };
            assert!(
                return_is_deterministic(&projection.items[0].expression, &empty),
                "expected deterministic: {query}"
            );
        }
    }

    #[test]
    fn unrelated_map_parameters_and_duration_maps_stay_deterministic() {
        let empty = params(&[("props", map(&[]))]);
        let tz_like = params(&[(
            "props",
            map(&[("timezone", Value::String("+01:00".into()))]),
        )]);
        for query in [
            "MATCH (n:Item) RETURN $props AS props",
            "MATCH (n:Item {props: $props}) RETURN n.id",
            "MATCH (n:Item) WHERE n.props = $props RETURN n.id",
            "MATCH (n:Item) RETURN duration({}) AS dur",
            "MATCH (n:Item) WHERE n.d = duration({}) RETURN n.id",
            "MATCH (n:Item) RETURN duration($props) AS dur",
            "MATCH (n:Item) WHERE n.d = duration($props) RETURN n.id",
            "MATCH (n:Item) WHERE datetime({epochMillis: n.createdMs}) < datetime('2026-01-01T00:00Z') RETURN n.id",
        ] {
            assert!(
                pipeline_is_deterministic_with_params(query, &empty),
                "expected deterministic with empty map: {query}"
            );
            assert!(
                pipeline_is_deterministic_with_params(query, &tz_like),
                "expected deterministic with timezone map: {query}"
            );
        }
    }

    #[test]
    fn temporal_constructor_parameters_are_checked_across_clauses() {
        let clock_params = [
            params(&[("tz", map(&[]))]),
            params(&[("tz", map(&[("timezone", Value::String("+01:00".into()))]))]),
            params(&[("tz", map(&[("TIMEZONE", Value::String("+01:00".into()))]))]),
            params(&[("tz", map(&[("year", Value::Null)]))]),
            params(&[(
                "tz",
                map(&[
                    ("year", Value::Null),
                    ("timezone", Value::String("+01:00".into())),
                ]),
            )]),
        ];
        let deterministic_params = [
            params(&[(
                "tz",
                map(&[
                    ("year", Value::Int(2026)),
                    ("month", Value::Int(10)),
                    ("day", Value::Int(30)),
                ]),
            )]),
            params(&[("tz", Value::String("2026-10-30T12:00:00Z".into()))]),
            params(&[("tz", Value::Null)]),
        ];

        for query in [
            "MATCH (n:Item {at: datetime($tz)}) RETURN n.id",
            "MATCH (n:Item) WHERE n.at < datetime($tz) RETURN n.id",
            "MATCH (n:Item) WITH datetime($tz) AS dt RETURN dt",
            "MATCH (n:Item) RETURN datetime($tz) AS dt",
            "MATCH (n:Item) RETURN n.id ORDER BY datetime($tz)",
        ] {
            for clock in &clock_params {
                assert!(
                    !pipeline_is_deterministic_with_params(query, clock),
                    "expected non-deterministic for {query} with {clock:?}"
                );
            }
            for deterministic in &deterministic_params {
                assert!(
                    pipeline_is_deterministic_with_params(query, deterministic),
                    "expected deterministic for {query} with {deterministic:?}"
                );
            }
        }
    }

    #[test]
    fn constructor_map_literals_check_null_entries_and_parameters() {
        let empty = BTreeMap::new();
        let null_y = params(&[("y", Value::Null)]);
        let set_y = params(&[("y", Value::Int(2026))]);
        for query in [
            "MATCH (n:Item {at: datetime({year: $y, timezone: '+01:00'})}) RETURN n.id",
            "MATCH (n:Item) WHERE n.at < datetime({year: $y, timezone: '+01:00'}) RETURN n.id",
            "MATCH (n:Item) RETURN datetime({year: $y, timezone: '+01:00'}) AS dt",
            "MATCH (n:Item) RETURN n.id ORDER BY datetime({year: $y, timezone: '+01:00'})",
        ] {
            assert!(
                !pipeline_is_deterministic_with_params(query, &null_y),
                "expected non-deterministic with $y = NULL: {query}"
            );
            assert!(
                pipeline_is_deterministic_with_params(query, &set_y),
                "expected deterministic with $y = 2026: {query}"
            );
            // Missing parameter is not treated as NULL (planning reports it).
            assert!(
                pipeline_is_deterministic_with_params(query, &empty),
                "expected missing parameter not to be treated as NULL: {query}"
            );
        }

        // Literal NULL non-timezone entries and missing folded bounds keys are non-deterministic.
        for query in [
            "MATCH (n:Item) RETURN datetime({}) AS dt",
            "MATCH (n:Item) RETURN datetime({timezone: '+01:00'}) AS dt",
            "MATCH (n:Item) RETURN datetime({TIMEZONE: '+01:00'}) AS dt",
            "MATCH (n:Item) RETURN datetime({year: NULL}) AS dt",
            "MATCH (n:Item) RETURN datetime({year: NULL, timezone: '+01:00'}) AS dt",
            "MATCH (n:Item) WHERE n.at < datetime({year: NULL, TIMEZONE: '+01:00'}) RETURN n.id",
            "MATCH (n:Item) WHERE n.at < datetime({year: date.bounds('2026').missing, timezone: '+01:00'}) RETURN n.id",
            "MATCH (n:Item) WHERE n.at < datetime({year: datetime.bounds('2026').missing, timezone: '+01:00'}) RETURN n.id",
        ] {
            assert!(
                !pipeline_is_deterministic_with_params(query, &empty),
                "expected non-deterministic static clock map: {query}"
            );
        }

        // Known present bounds keys stay deterministic unless the bounds argument is NULL.
        assert!(pipeline_is_deterministic_with_params(
            "MATCH (n:Item) WHERE n.at < datetime({date: date.bounds('2026').start, timezone: '+01:00'}) RETURN n.id",
            &empty,
        ));
        assert!(!pipeline_is_deterministic_with_params(
            "MATCH (n:Item) WHERE n.at < datetime({date: date.bounds($q).start, timezone: '+01:00'}) RETURN n.id",
            &params(&[("q", Value::Null)]),
        ));
        assert!(pipeline_is_deterministic_with_params(
            "MATCH (n:Item) WHERE n.at < datetime({date: date.bounds($q).start, timezone: '+01:00'}) RETURN n.id",
            &params(&[("q", Value::String("2026".into()))]),
        ));

        // Scalar conversions (`Scalar::Conversion`) are never folded during
        // planning (execution always pins a fresh statement clock) and stay
        // cacheable, whereas `ValueExpressionKind::Conversion` is evaluated by
        // `bind_value` at plan time and stays conservatively non-deterministic
        // because invalid inputs yield NULL.
        assert!(pipeline_is_deterministic_with_params(
            "MATCH (n:Item) WHERE datetime({epochMillis: toInteger(n.createdMs)}) < datetime('2026-01-01T00:00Z') RETURN n.id",
            &empty,
        ));
        assert!(pipeline_is_deterministic_with_params(
            "MATCH (n:Item) WHERE n.at < datetime({year: toInteger($s), timezone: '+01:00'}) RETURN n.id",
            &params(&[("s", Value::String("2026".into()))]),
        ));
        let value_conversion_map =
            cypher::AstNode::synthetic(cypher::ValueExpressionKind::Temporal {
                function: hawdb_core::TemporalFunction::Construct(
                    hawdb_core::temporal::TemporalKind::DateTime,
                ),
                arguments: vec![cypher::AstNode::synthetic(
                    cypher::ValueExpressionKind::Map(BTreeMap::from([
                        (
                            "year".into(),
                            cypher::AstNode::synthetic(cypher::ValueExpressionKind::Conversion {
                                function: hawdb_core::ConversionFunction::ToInteger,
                                argument: Box::new(cypher::AstNode::synthetic(
                                    cypher::ValueExpressionKind::Parameter("s".into()),
                                )),
                            }),
                        ),
                        (
                            "timezone".into(),
                            cypher::AstNode::synthetic(cypher::ValueExpressionKind::Literal(
                                Value::String("+01:00".into()),
                            )),
                        ),
                    ])),
                )],
            });
        assert!(!value_is_deterministic_with_params(
            &value_conversion_map,
            &params(&[("s", Value::String("2026".into()))]),
        ));
    }

    #[test]
    fn graph_algorithm_options_check_temporal_constructor_parameters() {
        let options = cypher::GraphAlgorithmOptions {
            max_iterations: Some(cypher::AstNode::synthetic(
                cypher::ValueExpressionKind::Temporal {
                    function: hawdb_core::TemporalFunction::Construct(
                        hawdb_core::temporal::TemporalKind::DateTime,
                    ),
                    arguments: vec![cypher::AstNode::synthetic(
                        cypher::ValueExpressionKind::Parameter("tz".into()),
                    )],
                },
            )),
            ..Default::default()
        };
        assert!(!graph_options_are_deterministic_with_params(
            &options,
            &params(&[("tz", map(&[]))]),
        ));
        assert!(graph_options_are_deterministic_with_params(
            &options,
            &params(&[("tz", map(&[("year", Value::Int(2026))]))]),
        ));
    }
}

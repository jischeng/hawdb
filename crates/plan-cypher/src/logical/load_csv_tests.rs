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

//! Binding `LOAD CSV` row sources and the per-row mutations they feed.

use super::*;
use hawdb_core::ConversionFunction;

fn plan_query(query: &str, parameters: &BTreeMap<String, Value>) -> Result<LogicalPlan> {
    plan_with_params(&hawdb_cypher::parse(query)?, parameters)
}

fn plan(query: &str) -> LogicalPlan {
    plan_query(query, &BTreeMap::new()).unwrap()
}

fn find_load_csv(plan: &LogicalPlan) -> Option<&LoadCsvSource> {
    match plan {
        LogicalPlan::LoadCsv { source } => Some(source),
        LogicalPlan::GraphMatch { input, .. } => input.as_deref().and_then(find_load_csv),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => find_load_csv(input),
        _ => None,
    }
}

fn row(property: &str) -> BatchMutationValue {
    BatchMutationValue::RowProperty(property.to_string())
}

fn to_integer(input: BatchMutationValue) -> BatchMutationValue {
    BatchMutationValue::Converted {
        function: ConversionFunction::ToInteger,
        input: Box::new(input),
    }
}

#[test]
fn read_pipelines_bind_a_parameter_source_leaf_without_its_value() {
    // The parameter value is resolved at execution; planning never reads it.
    let plan_without_value =
        plan("LOAD CSV FROM $f AS line RETURN line[0] AS first, size(line) AS n");
    let source =
        find_load_csv(&plan_without_value).unwrap_or_else(|| panic!("{plan_without_value:?}"));
    assert_eq!(
        source,
        &LoadCsvSource {
            location: CsvLocation::Parameter("f".to_string()),
            with_headers: false,
            field_terminator: b',',
            variable: "line".to_string(),
        }
    );
    assert!(format!("{plan_without_value:?}").contains("ListIndex"));
    let plan_with_value = plan_query(
        "LOAD CSV FROM $f AS line RETURN line[0] AS first, size(line) AS n",
        &BTreeMap::from([("f".to_string(), Value::String("/a.csv".to_string()))]),
    )
    .unwrap();
    assert_eq!(plan_with_value, plan_without_value);

    let plan = plan(
        "LOAD CSV WITH HEADERS FROM 'people.csv' AS row FIELDTERMINATOR '\\t' \
         WITH row WHERE toInteger(row.age) > 30 RETURN count(*) AS c",
    );
    let source = find_load_csv(&plan).unwrap_or_else(|| panic!("{plan:?}"));
    assert_eq!(
        source.location,
        CsvLocation::Literal("people.csv".to_string())
    );
    assert!(source.with_headers);
    assert_eq!(source.field_terminator, b'\t');
    assert!(format!("{plan:?}").contains("Conversion"), "{plan:?}");
}

#[test]
fn node_creation_binds_row_values_and_folds_static_conversions() {
    let query = "LOAD CSV WITH HEADERS FROM $f AS row FIELDTERMINATOR '|' \
         CREATE (:Person {id: toInteger(row.id), firstName: row.firstName, \
         rank: toInteger('7'), source: $source})";
    let error = plan_query(query, &BTreeMap::new()).unwrap_err();
    assert!(
        error.to_string().contains("missing parameter '$source'"),
        "{error}"
    );
    let plan = plan_query(
        query,
        &BTreeMap::from([("source".to_string(), Value::String("ldbc".to_string()))]),
    )
    .unwrap();
    let LogicalPlan::LoadCsvMutation { source, operation } = plan else {
        panic!("{plan:?}");
    };
    assert_eq!(source.location, CsvLocation::Parameter("f".to_string()));
    assert_eq!(source.field_terminator, b'|');
    assert_eq!(
        operation,
        BatchMutationOperation::CreateNode {
            label: "Person".to_string(),
            properties: BTreeMap::from([
                ("firstName".to_string(), row("firstName")),
                ("id".to_string(), to_integer(row("id"))),
                (
                    "rank".to_string(),
                    BatchMutationValue::Static(Value::Int(7))
                ),
                (
                    "source".to_string(),
                    BatchMutationValue::Static(Value::String("ldbc".to_string()))
                ),
            ]),
        }
    );
}

#[test]
fn matched_endpoints_feed_one_relationship_create_per_row() {
    let plan = plan(
        "LOAD CSV WITH HEADERS FROM $f AS row FIELDTERMINATOR '|' \
         MATCH (a:Person {id: toInteger(row.src)}), (b:Person {id: toInteger(row.dst)}) \
         CREATE (a)-[:KNOWS {creationDate: toInteger(row.creationDate)}]->(b)",
    );
    let LogicalPlan::LoadCsvMutation { operation, .. } = plan else {
        panic!("{plan:?}");
    };
    assert_eq!(
        operation,
        BatchMutationOperation::CreateMatchedRelationship(Box::new(BatchMatchedRelationship {
            source_label: "Person".to_string(),
            source_properties: BTreeMap::from([("id".to_string(), to_integer(row("src")))]),
            target_label: "Person".to_string(),
            target_properties: BTreeMap::from([("id".to_string(), to_integer(row("dst")))]),
            rel_type: "KNOWS".to_string(),
            rel_properties: BTreeMap::from([(
                "creationDate".to_string(),
                to_integer(row("creationDate"))
            )]),
        }))
    );
}

#[test]
fn list_rows_bind_indexes_and_merge_on_create_values() {
    let plan = plan(
        "LOAD CSV FROM $f AS line MERGE (c:City {name: line[1]}) \
         ON CREATE SET c.code = toInteger(line[-1])",
    );
    let LogicalPlan::LoadCsvMutation { operation, .. } = plan else {
        panic!("{plan:?}");
    };
    assert_eq!(
        operation,
        BatchMutationOperation::MergeNode {
            label: "City".to_string(),
            match_properties: BTreeMap::from([(
                "name".to_string(),
                BatchMutationValue::RowIndex(1)
            )]),
            on_create_properties: BTreeMap::from([(
                "code".to_string(),
                to_integer(BatchMutationValue::RowIndex(-1))
            )]),
        }
    );
}

#[test]
fn unwind_shares_the_matched_relationship_row_mutation() {
    let parameters = BTreeMap::from([(
        "rows".to_string(),
        Value::List(vec![Value::Map(BTreeMap::from([
            ("src".to_string(), Value::Int(1)),
            ("dst".to_string(), Value::Int(2)),
        ]))]),
    )]);
    let plan = plan_query(
        "UNWIND $rows AS r MATCH (a:P {id: r.src}), (b:P {id: r.dst}) CREATE (a)-[:R]->(b)",
        &parameters,
    )
    .unwrap();
    let LogicalPlan::UnwindMutation {
        rows, operation, ..
    } = plan
    else {
        panic!("{plan:?}");
    };
    assert_eq!(rows.len(), 1);
    assert!(matches!(
        operation,
        BatchMutationOperation::CreateMatchedRelationship(_)
    ));
}

#[test]
fn unsupported_compositions_fail_with_semantic_errors() {
    for (query, message) in [
        (
            "MATCH (n:P) LOAD CSV FROM $f AS line RETURN line",
            "only as the first clause",
        ),
        (
            "LOAD CSV FROM $f AS line LOAD CSV FROM $f AS other RETURN line",
            "only as the first clause",
        ),
        (
            "LOAD CSV FROM $f AS line WITH line CREATE (:P {v: line[0]})",
            "exactly one following mutation clause",
        ),
        (
            "LOAD CSV FROM $f AS line OPTIONAL MATCH (a:P {id: line[0]}) CREATE (:Q)",
            "do not support OPTIONAL MATCH",
        ),
        (
            "LOAD CSV FROM $f AS line MATCH (a:P), (b:P) WHERE a.id = 1 CREATE (a)-[:R]->(b)",
            "does not support WHERE",
        ),
        (
            "LOAD CSV FROM $f AS line MATCH (a:P {id: line[0]}) SET a.v = line[1]",
            "SET and DELETE require a bound mutation target",
        ),
        (
            "LOAD CSV FROM $f AS line MATCH (a:P), (b:P) MERGE (a)-[:R]->(b)",
            "MERGE currently supports one node pattern",
        ),
        (
            "LOAD CSV FROM $f AS line CREATE (:P {v: other.x})",
            "does not reference row variable 'line'",
        ),
        (
            "LOAD CSV FROM $f AS line CREATE (:P {v: line[0]})-[:R]->(:Q)",
            "one node pattern or a relationship between matched nodes",
        ),
        (
            "CREATE (:P {v: line[0]})",
            "requires an UNWIND or LOAD CSV mutation context",
        ),
    ] {
        let error = plan_query(query, &BTreeMap::new()).unwrap_err();
        assert!(
            matches!(error, HawDBError::Semantic(_)),
            "{query}: {error:?}"
        );
        assert!(error.to_string().contains(message), "{query}: {error}");
    }
}

#[test]
fn load_csv_plans_report_their_retained_heap_bytes() {
    use hawdb_core::RetainedHeapBytes;
    use std::mem::size_of;
    let source = LoadCsvSource {
        location: CsvLocation::Literal("people.csv".to_string()),
        with_headers: true,
        field_terminator: b',',
        variable: "row".to_string(),
    };
    let CsvLocation::Literal(path) = &source.location else {
        unreachable!();
    };
    let source_bytes = path.capacity() + source.variable.capacity();
    assert_eq!(source.retained_heap_bytes(), Some(source_bytes));
    assert_eq!(
        crate::PhysicalPlan::LoadCsvExec {
            source: source.clone()
        }
        .retained_heap_bytes(),
        Some(source_bytes)
    );
    let converted = to_integer(row("id"));
    let BatchMutationValue::Converted { input, .. } = &converted else {
        unreachable!();
    };
    // The boxed input's slot and its property name.
    let converted_bytes = size_of::<BatchMutationValue>() + "id".len();
    assert_eq!(input.as_ref().retained_heap_bytes(), Some("id".len()));
    assert_eq!(converted.retained_heap_bytes(), Some(converted_bytes));
    let operation =
        BatchMutationOperation::CreateMatchedRelationship(Box::new(BatchMatchedRelationship {
            source_label: "Person".to_string(),
            source_properties: BTreeMap::from([("id".to_string(), converted)]),
            target_label: String::new(),
            target_properties: BTreeMap::new(),
            rel_type: "KNOWS".to_string(),
            rel_properties: BTreeMap::from([("i".to_string(), BatchMutationValue::RowIndex(2))]),
        }));
    let mutation = crate::PhysicalPlan::LoadCsvMutation {
        source,
        operation: operation.clone(),
    };
    let operation_bytes = operation.retained_heap_bytes().unwrap();
    assert!(operation_bytes > size_of::<BatchMatchedRelationship>() + converted_bytes);
    assert_eq!(
        mutation.retained_heap_bytes(),
        Some(source_bytes + operation_bytes)
    );
}

#[test]
fn batch_mutations_bind_temporal_constructors_maps_and_static_folding() {
    use hawdb_core::{RetainedHeapBytes, TemporalFunction, TemporalKind};

    let plan = plan(
        "LOAD CSV WITH HEADERS FROM $f AS row \
         CREATE (:Event { \
             d: date(row.d), \
             built: date({year: toInteger(row.y), month: 10, day: toInteger(row.day)}), \
             trunc: date.truncate('month', date(row.d)), \
             span: duration.between(date(row.start), date(row.end)), \
             fixed: date('2026-10-30') \
         })",
    );
    let LogicalPlan::LoadCsvMutation { operation, .. } = plan else {
        panic!("{plan:?}");
    };
    let expected_date = BatchMutationValue::Temporal {
        function: TemporalFunction::Construct(TemporalKind::Date),
        arguments: vec![row("d")],
    };
    let expected_built = BatchMutationValue::Temporal {
        function: TemporalFunction::Construct(TemporalKind::Date),
        arguments: vec![BatchMutationValue::Map(BTreeMap::from([
            ("day".to_string(), to_integer(row("day"))),
            (
                "month".to_string(),
                BatchMutationValue::Static(Value::Int(10)),
            ),
            ("year".to_string(), to_integer(row("y"))),
        ]))],
    };
    let expected_trunc = BatchMutationValue::Temporal {
        function: TemporalFunction::Truncate(TemporalKind::Date),
        arguments: vec![
            BatchMutationValue::Static(Value::String("month".to_string())),
            expected_date.clone(),
        ],
    };
    let expected_span = BatchMutationValue::Temporal {
        function: TemporalFunction::DurationBetween,
        arguments: vec![
            BatchMutationValue::Temporal {
                function: TemporalFunction::Construct(TemporalKind::Date),
                arguments: vec![row("start")],
            },
            BatchMutationValue::Temporal {
                function: TemporalFunction::Construct(TemporalKind::Date),
                arguments: vec![row("end")],
            },
        ],
    };
    assert_eq!(
        operation,
        BatchMutationOperation::CreateNode {
            label: "Event".to_string(),
            properties: BTreeMap::from([
                ("built".to_string(), expected_built.clone()),
                ("d".to_string(), expected_date.clone()),
                (
                    "fixed".to_string(),
                    BatchMutationValue::Static(Value::Date(
                        hawdb_core::temporal::parse_date("2026-10-30").unwrap()
                    )),
                ),
                ("span".to_string(), expected_span),
                ("trunc".to_string(), expected_trunc),
            ]),
        }
    );

    // Retained heap accounting covers Temporal argument Vecs and Map trees.
    assert!(
        expected_date.retained_heap_bytes().unwrap()
            >= std::mem::size_of::<BatchMutationValue>() + "d".len()
    );
    assert!(
        expected_built.retained_heap_bytes().unwrap()
            > expected_date.retained_heap_bytes().unwrap()
    );

    // Fingerprints distinguish different temporal functions and map keys.
    let physical = |value: BatchMutationValue| crate::PhysicalPlan::LoadCsvMutation {
        source: LoadCsvSource {
            location: CsvLocation::Parameter("f".to_string()),
            with_headers: true,
            field_terminator: b',',
            variable: "row".to_string(),
        },
        operation: BatchMutationOperation::CreateNode {
            label: "Event".to_string(),
            properties: BTreeMap::from([("v".to_string(), value)]),
        },
    };
    let date_fp = physical(expected_date).instance_fingerprint();
    let datetime_fp = physical(BatchMutationValue::Temporal {
        function: TemporalFunction::Construct(TemporalKind::DateTime),
        arguments: vec![row("d")],
    })
    .instance_fingerprint();
    let built_fp = physical(expected_built).instance_fingerprint();
    assert_ne!(date_fp, datetime_fp);
    assert_ne!(date_fp, built_fp);
    assert!(date_fp.contains("date(row.1:d)"), "{date_fp}");
    assert!(
        built_fp.contains(
            "date({3:day:toInteger(row.3:day),5:month:int:10,4:year:toInteger(row.1:y)})"
        ),
        "{built_fp}"
    );

    // Wrong row variable inside temporal / map arguments fails with a semantic error.
    for query in [
        "LOAD CSV WITH HEADERS FROM $f AS row CREATE (:Event {d: date(other.d)})",
        "LOAD CSV WITH HEADERS FROM $f AS row CREATE (:Event {d: date({year: toInteger(other.y), month: 1, day: 1})})",
        "LOAD CSV FROM $f AS line CREATE (:Event {d: date(other[0])})",
    ] {
        let error = plan_query(query, &BTreeMap::new()).unwrap_err();
        assert!(matches!(error, HawDBError::Semantic(_)), "{query}: {error:?}");
        assert!(
            error.to_string().contains("does not reference row variable"),
            "{query}: {error}"
        );
    }

    // UNWIND relationship MERGE supports temporal functions in WHERE endpoint filters
    // and ON CREATE SET on the batch path.
    let parameters = BTreeMap::from([(
        "rows".to_string(),
        Value::List(vec![Value::Map(BTreeMap::from([
            ("a".to_string(), Value::String("2026-10-30".to_string())),
            ("b".to_string(), Value::String("2026-10-31".to_string())),
            (
                "ts".to_string(),
                Value::String("2026-10-30T12:00:00Z".to_string()),
            ),
        ]))]),
    )]);
    let merge_plan = plan_query(
        "UNWIND $rows AS row \
         MATCH (a:Event), (b:Event) \
         WHERE a.day = date(row.a) AND b.day = date(row.b) \
         MERGE (a)-[r:FOLLOWS]->(b) \
         ON CREATE SET r.at = datetime(row.ts)",
        &parameters,
    )
    .unwrap();
    let LogicalPlan::UnwindMutation {
        operation: BatchMutationOperation::MergeRelationship(merge),
        ..
    } = merge_plan
    else {
        panic!("expected batch MergeRelationship, got {merge_plan:?}");
    };
    assert_eq!(
        merge.source_properties["day"],
        BatchMutationValue::Temporal {
            function: TemporalFunction::Construct(TemporalKind::Date),
            arguments: vec![row("a")],
        }
    );
    assert_eq!(
        merge.target_properties["day"],
        BatchMutationValue::Temporal {
            function: TemporalFunction::Construct(TemporalKind::Date),
            arguments: vec![row("b")],
        }
    );
    assert_eq!(
        merge.on_create_properties["at"],
        BatchMutationValue::Temporal {
            function: TemporalFunction::Construct(TemporalKind::DateTime),
            arguments: vec![row("ts")],
        }
    );

    // Clock-reading temporal calls (0-arg, timezone-only map, empty map, or
    // map whose non-NULL entries are all timezone) must not fold at plan time.
    let clock_plan = plan_query(
        "LOAD CSV WITH HEADERS FROM $f AS row \
         CREATE (:ClockCheck { \
             now: datetime(), \
             tz_fixed: datetime({timezone: '+02:00'}), \
             empty_map: date({}), \
             null_map: date({year: NULL}), \
             now_text: toString(datetime()), \
             fixed: date('2026-10-30') \
         })",
        &BTreeMap::new(),
    )
    .unwrap();
    let LogicalPlan::LoadCsvMutation {
        operation: BatchMutationOperation::CreateNode { properties, .. },
        ..
    } = clock_plan
    else {
        panic!("{clock_plan:?}");
    };
    assert!(
        matches!(properties["now"], BatchMutationValue::Temporal { .. }),
        "datetime() must stay dynamic for staging clock: {:?}",
        properties["now"]
    );
    assert!(
        matches!(properties["tz_fixed"], BatchMutationValue::Temporal { .. }),
        "datetime({{timezone: ...}}) must stay dynamic for staging clock: {:?}",
        properties["tz_fixed"]
    );
    assert!(
        matches!(properties["empty_map"], BatchMutationValue::Temporal { .. }),
        "date({{}}) must stay dynamic for staging clock: {:?}",
        properties["empty_map"]
    );
    assert!(
        matches!(properties["null_map"], BatchMutationValue::Temporal { .. }),
        "date({{year: NULL}}) must stay dynamic for staging clock: {:?}",
        properties["null_map"]
    );
    assert!(
        matches!(properties["now_text"], BatchMutationValue::Converted { .. }),
        "toString(datetime()) must stay dynamic for staging clock: {:?}",
        properties["now_text"]
    );
    assert!(
        matches!(properties["fixed"], BatchMutationValue::Static(_)),
        "date('2026-10-30') should still fold statically: {:?}",
        properties["fixed"]
    );

    // Relationship MERGE WHERE supports negative list indexes and reversed
    // `temporal = endpoint.prop` equalities on the batch path.
    let list_params = BTreeMap::from([(
        "rows".to_string(),
        Value::List(vec![Value::List(vec![
            Value::String("2026-10-30".to_string()),
            Value::String("2026-10-31".to_string()),
        ])]),
    )]);
    let neg_idx_plan = plan_query(
        "UNWIND $rows AS row \
         MATCH (a:Event), (b:Event) \
         WHERE a.day = date(row[0]) AND b.day = date(row[-1]) \
         MERGE (a)-[r:NEG]->(b)",
        &list_params,
    )
    .unwrap();
    let LogicalPlan::UnwindMutation {
        operation: BatchMutationOperation::MergeRelationship(neg_merge),
        ..
    } = neg_idx_plan
    else {
        panic!("expected batch MergeRelationship for negative index, got {neg_idx_plan:?}");
    };
    assert_eq!(
        neg_merge.target_properties["day"],
        BatchMutationValue::Temporal {
            function: TemporalFunction::Construct(TemporalKind::Date),
            arguments: vec![BatchMutationValue::RowIndex(-1)],
        }
    );

    let rev_eq_plan = plan_query(
        "UNWIND $rows AS row \
         MATCH (a:Event), (b:Event) \
         WHERE date(row.a) = a.day AND date(row.b) = b.day \
         MERGE (a)-[r:REV]->(b)",
        &parameters,
    )
    .unwrap();
    let LogicalPlan::UnwindMutation {
        operation: BatchMutationOperation::MergeRelationship(rev_merge),
        ..
    } = rev_eq_plan
    else {
        panic!("expected batch MergeRelationship for reversed equality, got {rev_eq_plan:?}");
    };
    assert_eq!(
        rev_merge.source_properties["day"],
        BatchMutationValue::Temporal {
            function: TemporalFunction::Construct(TemporalKind::Date),
            arguments: vec![row("a")],
        }
    );
    assert_eq!(
        rev_merge.target_properties["day"],
        BatchMutationValue::Temporal {
            function: TemporalFunction::Construct(TemporalKind::Date),
            arguments: vec![row("b")],
        }
    );

    // Spaced unary minus inside negative list index stays on the batch path.
    let spaced_neg_plan = plan_query(
        "UNWIND $rows AS row \
         MATCH (a:Event), (b:Event) \
         WHERE a.day = date(row[0]) AND b.day = date(row[- 1]) \
         MERGE (a)-[r:NEG_SPACED]->(b)",
        &list_params,
    )
    .unwrap();
    let LogicalPlan::UnwindMutation {
        operation: BatchMutationOperation::MergeRelationship(spaced_neg_merge),
        ..
    } = spaced_neg_plan
    else {
        panic!(
            "expected batch MergeRelationship for spaced negative index, got {spaced_neg_plan:?}"
        );
    };
    assert_eq!(
        spaced_neg_merge.target_properties["day"],
        BatchMutationValue::Temporal {
            function: TemporalFunction::Construct(TemporalKind::Date),
            arguments: vec![BatchMutationValue::RowIndex(-1)],
        }
    );

    // Endpoint-to-endpoint equality must not be misbound as a row value.
    let endpoint_eq_plan = plan_query(
        "UNWIND $rows AS row \
         MATCH (a:Event), (b:Event) \
         WHERE a.day = b.day \
         MERGE (a)-[r:SAME]->(b)",
        &parameters,
    )
    .unwrap();
    assert!(
        !matches!(
            endpoint_eq_plan,
            LogicalPlan::UnwindMutation {
                operation: BatchMutationOperation::MergeRelationship(_),
                ..
            }
        ),
        "endpoint-to-endpoint equality must not bind as batch MergeRelationship: {endpoint_eq_plan:?}"
    );
}

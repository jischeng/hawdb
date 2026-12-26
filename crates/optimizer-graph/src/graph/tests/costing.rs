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

use super::super::{
    costing::{estimate_physical_plan_cost, estimate_physical_plan_cost_breakdown},
    OptimizerCatalog, OptimizerCatalogIndexes, OptimizerCatalogStatistics,
};
use hawdb_plan_cypher::{
    PhysicalPlan, Predicate, VectorExecutionResourceProfile, VectorPhysicalPlan,
};
use std::collections::BTreeMap;

fn assert_scalar_cost_matches_breakdown(plan: &PhysicalPlan, catalog: &OptimizerCatalog) {
    assert_eq!(
        estimate_physical_plan_cost(plan, catalog),
        estimate_physical_plan_cost_breakdown(plan, catalog).as_plan_cost()
    );
}

#[test]
fn source_segment_scan_preserves_scan_startup_cost_in_breakdown() {
    let catalog = OptimizerCatalog::new(
        OptimizerCatalogIndexes::default(),
        OptimizerCatalogStatistics {
            label_counts: BTreeMap::from([("Source".to_string(), 12)]),
            ..OptimizerCatalogStatistics::default()
        },
    );
    let plan = PhysicalPlan::SourceSegmentScan {
        variable: "source".to_string(),
        predicate: Predicate::ConstantBool(true),
    };

    let breakdown = estimate_physical_plan_cost_breakdown(&plan, &catalog);

    assert_eq!(breakdown.estimated_rows, 12);
    assert_eq!(breakdown.random_io, 4);
    assert_eq!(breakdown.sequential_io, 12);
    assert_eq!(breakdown.cost, 20);
    assert_scalar_cost_matches_breakdown(&plan, &catalog);
}

#[test]
fn vector_seed_scan_preserves_total_cost_in_breakdown() {
    let catalog = OptimizerCatalog::default();
    let plan = PhysicalPlan::VectorSeedScan {
        embedding_parameter: "embedding".to_string(),
        output_external_id: true,
        metadata_filters: BTreeMap::new(),
        resource_profile: VectorExecutionResourceProfile {
            priority: 128,
            max_parallelism: 1,
            max_working_memory_bytes: None,
        },
        vector_plan: VectorPhysicalPlan::TopK {
            limit: 8,
            input: Box::new(VectorPhysicalPlan::Filter { fields: Vec::new() }),
        },
    };

    let breakdown = estimate_physical_plan_cost_breakdown(&plan, &catalog);

    assert_eq!(breakdown.estimated_rows, 8);
    assert_eq!(breakdown.cpu, 72);
    assert_eq!(breakdown.output_rows, 8);
    assert_eq!(breakdown.cost, 80);
    assert_scalar_cost_matches_breakdown(&plan, &catalog);
}

#[test]
fn recursive_plan_scalar_cost_is_the_breakdown_projection() {
    let catalog = OptimizerCatalog::new(
        OptimizerCatalogIndexes::default(),
        OptimizerCatalogStatistics {
            label_counts: BTreeMap::from([("Memory".to_string(), 32)]),
            ..OptimizerCatalogStatistics::default()
        },
    );
    let plan = PhysicalPlan::LimitExec {
        offset: 3,
        limit: Some(5),
        input: Box::new(PhysicalPlan::FilterExec {
            predicate: Predicate::ConstantBool(true),
            input: Box::new(PhysicalPlan::SeqNodeScan {
                variable: "memory".to_string(),
                label: "Memory".to_string(),
            }),
        }),
    };

    assert_scalar_cost_matches_breakdown(&plan, &catalog);
}

/// A relationship-seeded scan is costed at its estimated seeds: an `IN` list
/// scales the one-value estimate by its distinct non-NULL values, an empty or
/// all-NULL list seeds nothing, and an unlabeled scan counts every node
/// (#1548).
#[test]
fn relationship_seeded_scan_costs_in_lists_and_unlabeled_sources() {
    let catalog = OptimizerCatalog::new(
        OptimizerCatalogIndexes::default(),
        OptimizerCatalogStatistics {
            label_counts: BTreeMap::from([("Entity".to_string(), 1_000)]),
            rel_type_counts: BTreeMap::from([("LINK".to_string(), 2_000)]),
            rel_property_distinct_counts: BTreeMap::from([(
                ("LINK".to_string(), "offset".to_string()),
                2_000,
            )]),
            ..OptimizerCatalogStatistics::default()
        }
        .with_node_count(5_000),
    );
    let seeded = |label: &str, values: Option<Vec<hawdb_core::Value>>| {
        let plan = PhysicalPlan::RelationshipSeededNodeScan {
            variable: "s".to_string(),
            label: label.to_string(),
            rel_type: "LINK".to_string(),
            rel_properties: BTreeMap::new(),
            rel_property_in: values.map(|values| ("offset".to_string(), values)),
            direction: hawdb_cypher::RelationshipDirection::Outgoing,
        };
        assert_scalar_cost_matches_breakdown(&plan, &catalog);
        estimate_physical_plan_cost_breakdown(&plan, &catalog).estimated_rows
    };
    use hawdb_core::Value::{Int, Null};
    let one = seeded("", Some(vec![Int(1)]));
    assert_eq!(one, 1);
    assert_eq!(
        seeded("", Some(vec![Int(1), Int(2), Int(2), Null])),
        2 * one
    );
    assert!(seeded("", Some(vec![Int(1), Int(2), Int(3)])) > one);
    // Nothing matches; the cost keeps its one-row floor.
    for values in [Vec::new(), vec![Null]] {
        assert_eq!(
            catalog.estimate_seeded_relationships(
                "LINK",
                &BTreeMap::new(),
                Some(("offset", &values))
            ),
            0
        );
        assert_eq!(seeded("", Some(values)), 1);
    }
    // Without constraints every relationship of the type is a candidate.
    assert_eq!(seeded("", None), 2_000);
    assert_eq!(catalog.scan_population(""), 5_000);
    assert_eq!(catalog.scan_population("Entity"), 1_000);
}

#[test]
fn multi_label_patterns_cost_combined_population_across_operators() {
    use hawdb_plan_cypher::{
        AggregateFunction, AggregateTarget, Aggregation, GraphMatchHashJoin, GraphMatchNode,
        GraphMatchProgram, GraphMatchStep, NodeProjectionAccess, Projection, ProjectionExpression,
        SortDirection, SortItem, SortKey,
    };

    let catalog = OptimizerCatalog::new(
        OptimizerCatalogIndexes::default(),
        OptimizerCatalogStatistics {
            label_counts: BTreeMap::from([
                ("Post".to_string(), 120),
                ("Comment".to_string(), 80),
                ("Combined".to_string(), 200),
                ("Author".to_string(), 10),
            ]),
            ..OptimizerCatalogStatistics::default()
        },
    );

    // 1. SeqNodeScan
    let multi_scan = PhysicalPlan::SeqNodeScan {
        variable: "n".to_string(),
        label: "Post:Comment".to_string(),
    };
    let single_scan = PhysicalPlan::SeqNodeScan {
        variable: "n".to_string(),
        label: "Combined".to_string(),
    };
    let multi_scan_cost = estimate_physical_plan_cost_breakdown(&multi_scan, &catalog);
    let single_scan_cost = estimate_physical_plan_cost_breakdown(&single_scan, &catalog);
    assert_eq!(multi_scan_cost.estimated_rows, 200);
    assert_eq!(multi_scan_cost, single_scan_cost);
    assert_scalar_cost_matches_breakdown(&multi_scan, &catalog);

    // 2. NodeProjectionScanExec
    let proj_scan = |label: &str| PhysicalPlan::NodeProjectionScanExec {
        variable: "n".to_string(),
        label: label.to_string(),
        access: NodeProjectionAccess::LabelScan,
        required_properties: vec!["id".to_string()],
        predicate: None,
        items: vec![Projection {
            expression: ProjectionExpression::Property {
                variable: "n".to_string(),
                property: "id".to_string(),
            },
            name: "id".to_string(),
        }],
    };
    let multi_proj = proj_scan("Post:Comment");
    let single_proj = proj_scan("Combined");
    let multi_proj_cost = estimate_physical_plan_cost_breakdown(&multi_proj, &catalog);
    assert_eq!(multi_proj_cost.estimated_rows, 200);
    assert_eq!(
        multi_proj_cost,
        estimate_physical_plan_cost_breakdown(&single_proj, &catalog)
    );
    assert_scalar_cost_matches_breakdown(&multi_proj, &catalog);

    // 3. GraphMatchExec
    let graph_match = |label: &str| PhysicalPlan::GraphMatchExec {
        program: GraphMatchProgram {
            imports: Vec::new(),
            introduced: vec!["n".to_string()],
            projected_nodes: BTreeMap::new(),
            projected_relationships: BTreeMap::new(),
            steps: vec![GraphMatchStep::Node(GraphMatchNode {
                variable: "n".to_string(),
                label: label.to_string(),
                properties: BTreeMap::new(),
            })],
            predicate: None,
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            optional: false,
            hash_join: None,
            id_set_conjuncts: Vec::new(),
            seeded_union: Vec::new(),
        },
        input: None,
    };
    let multi_match = graph_match("Post:Comment");
    let multi_match_cost = estimate_physical_plan_cost_breakdown(&multi_match, &catalog);
    assert_eq!(multi_match_cost.estimated_rows, 200);
    assert_eq!(
        multi_match_cost,
        estimate_physical_plan_cost_breakdown(&graph_match("Combined"), &catalog)
    );
    assert_scalar_cost_matches_breakdown(&multi_match, &catalog);

    // 3b. GraphMatchExec structural() fallback (triggered by hash_join)
    let structural_graph_match = |label: &str| PhysicalPlan::GraphMatchExec {
        program: GraphMatchProgram {
            imports: Vec::new(),
            introduced: vec!["n".to_string()],
            projected_nodes: BTreeMap::new(),
            projected_relationships: BTreeMap::new(),
            steps: vec![GraphMatchStep::Node(GraphMatchNode {
                variable: "n".to_string(),
                label: label.to_string(),
                properties: BTreeMap::new(),
            })],
            predicate: None,
            predicate_steps: Vec::new(),
            edge_predicates: Vec::new(),
            optional: false,
            hash_join: Some(GraphMatchHashJoin {
                key: "a".to_string(),
                build_conjuncts: Vec::new(),
                residual_order: Vec::new(),
                residual_placed: 0,
                probe_conjuncts: 0,
            }),
            id_set_conjuncts: Vec::new(),
            seeded_union: Vec::new(),
        },
        input: Some(Box::new(PhysicalPlan::SeqNodeScan {
            variable: "a".to_string(),
            label: "Author".to_string(),
        })),
    };
    let multi_structural = structural_graph_match("Post:Comment");
    let multi_structural_cost = estimate_physical_plan_cost_breakdown(&multi_structural, &catalog);
    let single_structural_cost =
        estimate_physical_plan_cost_breakdown(&structural_graph_match("Combined"), &catalog);
    let one_row_structural_cost =
        estimate_physical_plan_cost_breakdown(&structural_graph_match("Missing"), &catalog);
    assert_eq!(multi_structural_cost.estimated_rows, 2_000);
    assert_eq!(one_row_structural_cost.estimated_rows, 10);
    assert_eq!(multi_structural_cost, single_structural_cost);
    assert!(multi_structural_cost.cost > one_row_structural_cost.cost);
    // Hash-join structural() builds once (work = input_rows + label_count = 210),
    // distinguishing this fallback from statistical_walk's per-input-row work.
    assert!(
        multi_structural_cost.random_io < 500,
        "{multi_structural_cost:?}"
    );
    assert_scalar_cost_matches_breakdown(&multi_structural, &catalog);

    // 4. NodeCartesianProduct
    let cartesian = PhysicalPlan::NodeCartesianProductExec {
        left: Box::new(multi_scan.clone()),
        right: Box::new(PhysicalPlan::SeqNodeScan {
            variable: "a".to_string(),
            label: "Author".to_string(),
        }),
    };
    let cartesian_cost = estimate_physical_plan_cost_breakdown(&cartesian, &catalog);
    assert_eq!(cartesian_cost.estimated_rows, 2_000);
    assert_scalar_cost_matches_breakdown(&cartesian, &catalog);

    // 5. Blocking operators: TopNExec and AggregateExec(COUNT DISTINCT)
    let top_n = |input: PhysicalPlan| PhysicalPlan::TopNExec {
        items: vec![SortItem {
            key: SortKey::Property {
                variable: "n".to_string(),
                property: "id".to_string(),
            },
            direction: SortDirection::Asc,
        }],
        offset: 0,
        limit: 5,
        input: Box::new(input),
    };
    let multi_top_n = top_n(multi_scan.clone());
    let one_row_top_n = top_n(PhysicalPlan::SeqNodeScan {
        variable: "n".to_string(),
        label: "Missing".to_string(),
    });
    let multi_top_n_cost = estimate_physical_plan_cost_breakdown(&multi_top_n, &catalog);
    let single_top_n_cost =
        estimate_physical_plan_cost_breakdown(&top_n(single_scan.clone()), &catalog);
    let one_row_top_n_cost = estimate_physical_plan_cost_breakdown(&one_row_top_n, &catalog);
    assert_eq!(multi_top_n_cost, single_top_n_cost);
    assert!(multi_top_n_cost.cost > one_row_top_n_cost.cost);
    assert_scalar_cost_matches_breakdown(&multi_top_n, &catalog);

    let count_distinct = |input: PhysicalPlan| PhysicalPlan::AggregateExec {
        graph_keys: Default::default(),
        group_keys: Vec::new(),
        items: vec![Aggregation {
            function: AggregateFunction::Count,
            target: AggregateTarget::Variable("n".to_string()),
            distinct: true,
            name: "cnt".to_string(),
        }],
        input: Box::new(input),
    };
    let multi_agg = count_distinct(multi_scan);
    let one_row_agg = count_distinct(PhysicalPlan::SeqNodeScan {
        variable: "n".to_string(),
        label: "Missing".to_string(),
    });
    let multi_agg_cost = estimate_physical_plan_cost_breakdown(&multi_agg, &catalog);
    let single_agg_cost =
        estimate_physical_plan_cost_breakdown(&count_distinct(single_scan), &catalog);
    let one_row_agg_cost = estimate_physical_plan_cost_breakdown(&one_row_agg, &catalog);
    assert_eq!(multi_agg_cost, single_agg_cost);
    assert!(multi_agg_cost.cost > one_row_agg_cost.cost);
    assert_scalar_cost_matches_breakdown(&multi_agg, &catalog);
}

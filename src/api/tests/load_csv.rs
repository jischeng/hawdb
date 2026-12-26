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

//! Cypher `LOAD CSV` through the embedded `Database` API.

use super::*;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

const PERSONS: &str = "id|firstName|lastName|age\n\
                       1|Ann|Lee|34\n\
                       2|Bo|\"Smith, Jr.\"|28\n\
                       3|Cy||\n";
const KNOWS: &str = "src|dst|creationDate\n\
                     1|2|100\n\
                     2|3|200\n\
                     1|3|300\n\
                     1|9|400\n\
                     |2|500\n";
const CREATE_PERSONS: &str = "LOAD CSV WITH HEADERS FROM $f AS row FIELDTERMINATOR '|' \
     CREATE (:Person {id: toInteger(row.id), firstName: row.firstName})";
const CREATE_KNOWS: &str = "LOAD CSV WITH HEADERS FROM $f AS row FIELDTERMINATOR '|' \
     MATCH (a:Person {id: toInteger(row.src)}), (b:Person {id: toInteger(row.dst)}) \
     CREATE (a)-[:KNOWS {creationDate: toInteger(row.creationDate)}]->(b)";

/// A unique import directory, removed with its parent on drop.
struct ImportDir {
    base: PathBuf,
    root: PathBuf,
}

impl ImportDir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let base = std::env::temp_dir().join(format!(
            "hawdb-load-csv-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&base);
        let root = base.join("import");
        std::fs::create_dir_all(&root).unwrap();
        Self { base, root }
    }

    fn write(&self, name: &str, contents: impl AsRef<[u8]>) -> String {
        let path = self.root.join(name);
        std::fs::write(&path, contents).unwrap();
        path.to_str().unwrap().to_string()
    }

    fn config(&self) -> DatabaseConfig {
        DatabaseConfig {
            csv_import_root: Some(self.root.clone()),
            ..DatabaseConfig::default()
        }
    }

    fn database(&self) -> Database {
        Database::new_with_config(self.config())
    }
}

impl Drop for ImportDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.base);
    }
}

fn file(path: &str) -> BTreeMap<String, Value> {
    BTreeMap::from([("f".to_string(), Value::String(path.to_string()))])
}

fn string(value: &str) -> Value {
    Value::String(value.to_string())
}

fn column(output: &QueryOutput, name: &str) -> Vec<Value> {
    output.rows.iter().map(|row| row[name].clone()).collect()
}

fn count(db: &mut Database, query: &str) -> i64 {
    match &db.query(query).unwrap().rows[0]["c"] {
        Value::Int(count) => *count,
        other => panic!("expected count, got {other:?}"),
    }
}

fn load_people(dir: &ImportDir, db: &mut Database) {
    let persons = dir.write("persons.csv", PERSONS);
    db.query_with_params(CREATE_PERSONS, &file(&persons))
        .unwrap();
}

#[test]
fn ldbc_style_node_and_relationship_loads_compose_with_create_and_match() {
    let dir = ImportDir::new("ldbc");
    let mut db = dir.database();
    load_people(&dir, &mut db);
    let people = db
        .query("MATCH (p:Person) RETURN p.id AS id, p.firstName AS name ORDER BY id")
        .unwrap();
    assert_eq!(column(&people, "id"), [1, 2, 3].map(Value::Int));
    assert_eq!(
        column(&people, "name"),
        [string("Ann"), string("Bo"), string("Cy")]
    );

    let knows = dir.write("knows.csv", KNOWS);
    db.query_with_params(CREATE_KNOWS, &file(&knows)).unwrap();
    let edges = db
        .query(
            "MATCH (a:Person)-[k:KNOWS]->(b:Person) \
             RETURN a.id AS src, b.id AS dst, k.creationDate AS created ORDER BY created",
        )
        .unwrap();
    // `1|9` has no target and `|2` has a NULL source, so neither matches.
    assert_eq!(column(&edges, "src"), [1, 2, 1].map(Value::Int));
    assert_eq!(column(&edges, "dst"), [2, 3, 3].map(Value::Int));
    assert_eq!(column(&edges, "created"), [100, 200, 300].map(Value::Int));
}

#[test]
fn empty_header_fields_are_null_and_create_omits_null_properties() {
    let dir = ImportDir::new("nulls");
    let mut db = dir.database();
    let path = dir.write("people.csv", "id,name,nick\n1,,\"\"\n");
    db.query_with_params(
        "LOAD CSV WITH HEADERS FROM $f AS row \
         CREATE (:P {id: toInteger(row.id), name: row.name, nick: row.nick})",
        &file(&path),
    )
    .unwrap();
    let row = db
        .query("MATCH (p:P) RETURN coalesce(p.name, 'none') AS missing, p.nick AS nick")
        .unwrap()
        .rows[0]
        .clone();
    assert_eq!(row["missing"], string("none"));
    assert_eq!(row["nick"], string(""));
}

#[test]
fn list_rows_project_index_size_and_count() {
    let dir = ImportDir::new("list");
    let mut db = dir.database();
    let path = dir.write(
        "lines.csv",
        "\u{feff}a,b,c\r\n\"multi\nline\",\"q\"\"uote\"\r\n\r\nlast\r\n",
    );
    let output = db
        .query_with_params(
            "LOAD CSV FROM $f AS line RETURN line[0] AS first, size(line) AS n",
            &file(&path),
        )
        .unwrap();
    assert_eq!(
        column(&output, "first"),
        [string("a"), string("multi\nline"), string("last")]
    );
    assert_eq!(column(&output, "n"), [3, 2, 1].map(Value::Int));
    let total = db
        .query_with_params(
            "LOAD CSV FROM $f AS line RETURN count(*) AS c",
            &file(&path),
        )
        .unwrap();
    assert_eq!(total.rows[0]["c"], Value::Int(3));

    // Neo4j-style URL: the path is relative to the import directory.
    let file_url = format!(
        "file:///{}",
        std::path::Path::new(&path)
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
    );
    let literal = db
        .query(&format!(
            "LOAD CSV FROM '{file_url}' AS line RETURN line[1] AS second"
        ))
        .unwrap();
    assert_eq!(
        column(&literal, "second"),
        [string("b"), string("q\"uote"), Value::Null]
    );
}

#[test]
fn header_rows_compose_with_with_where_order_and_conversions() {
    let dir = ImportDir::new("with");
    let mut db = dir.database();
    let path = dir.write("persons.csv", PERSONS);
    let output = db
        .query_with_params(
            "LOAD CSV WITH HEADERS FROM $f AS row FIELDTERMINATOR '|' \
             WITH row, toInteger(row.age) AS age WHERE age > 30 OR row.age IS NULL \
             RETURN row.firstName AS name, age, toString(age) AS text, \
             toFloat(row.id) AS id, toBoolean('TRUE') AS flag ORDER BY name",
            &file(&path),
        )
        .unwrap();
    assert_eq!(column(&output, "name"), [string("Ann"), string("Cy")]);
    assert_eq!(column(&output, "age"), [Value::Int(34), Value::Null]);
    assert_eq!(column(&output, "text"), [string("34"), Value::Null]);
    assert_eq!(
        column(&output, "id"),
        [Value::Float(1.0), Value::Float(3.0)]
    );
    assert_eq!(
        column(&output, "flag"),
        [Value::Bool(true), Value::Bool(true)]
    );

    let tabs = dir.write("tabs.tsv", "x\ty\n1\t2\n");
    let output = db
        .query_with_params(
            "LOAD CSV WITH HEADERS FROM $f AS row FIELDTERMINATOR '\\t' \
             RETURN row.y AS y",
            &file(&tabs),
        )
        .unwrap();
    assert_eq!(column(&output, "y"), [string("2")]);
}

#[test]
fn list_rows_feed_merge_with_on_create_conversions() {
    let dir = ImportDir::new("merge");
    let mut db = dir.database();
    let path = dir.write("cities.csv", "10,Paris\n20,Rome\n30,Paris\n");
    db.query_with_params(
        "LOAD CSV FROM $f AS line MERGE (c:City {name: line[1]}) \
         ON CREATE SET c.code = toInteger(line[0])",
        &file(&path),
    )
    .unwrap();
    let output = db
        .query("MATCH (c:City) RETURN c.name AS name, c.code AS code ORDER BY name")
        .unwrap();
    assert_eq!(column(&output, "name"), [string("Paris"), string("Rome")]);
    assert_eq!(column(&output, "code"), [Value::Int(10), Value::Int(20)]);

    let nulls = dir.write("null.csv", "id\n\n,\n");
    let error = db
        .query_with_params(
            "LOAD CSV FROM $f AS line MERGE (c:City {name: line[1]})",
            &file(&nulls),
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("NULL value for property 'name'"),
        "{error}"
    );
}

#[test]
fn load_csv_is_refused_without_an_import_root() {
    let dir = ImportDir::new("disabled");
    let path = dir.write("persons.csv", PERSONS);
    let mut db = Database::new();
    for query in [
        "LOAD CSV FROM $f AS line RETURN count(*) AS c",
        CREATE_PERSONS,
    ] {
        let error = db.query_with_params(query, &file(&path)).unwrap_err();
        assert!(error.to_string().contains("csv_import_root"), "{error}");
    }
    assert_eq!(count(&mut db, "MATCH (p:Person) RETURN count(p) AS c"), 0);
}

#[test]
fn sources_outside_the_root_and_remote_urls_are_rejected() {
    let dir = ImportDir::new("escape");
    let outside = dir.base.join("outside.csv");
    std::fs::write(&outside, "secret\n").unwrap();
    let mut db = dir.database();
    let query = "LOAD CSV FROM $f AS line RETURN line[0] AS value";
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut rejected = vec![
        (
            "../outside.csv".to_string(),
            "outside the configured import directory",
        ),
        (
            outside.to_str().unwrap().to_string(),
            "outside the configured import directory",
        ),
        (
            "https://example.com/data.csv".to_string(),
            "supports only local files",
        ),
        (
            "http://example.com/data.csv".to_string(),
            "supports only local files",
        ),
    ];
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&outside, dir.root.join("link.csv")).unwrap();
        rejected.push((
            "link.csv".to_string(),
            "outside the configured import directory",
        ));
    }
    for (location, message) in rejected {
        let error = db.query_with_params(query, &file(&location)).unwrap_err();
        assert!(error.to_string().contains(message), "{location}: {error}");
    }
    let error = db
        .query("LOAD CSV FROM 'https://example.com/x.csv' AS line RETURN line")
        .unwrap_err();
    assert!(
        error.to_string().contains("supports only local files"),
        "{error}"
    );
}

#[test]
fn parameter_sources_are_rebound_for_every_execution() {
    let dir = ImportDir::new("rebind");
    let first = dir.write("first.csv", "a\nb\n");
    let second = dir.write("second.csv", "x\ny\nz\n");
    let mut db = dir.database();
    let query = "LOAD CSV FROM $f AS line RETURN line[0] AS value";
    let before = db.plan_cache_stats().unwrap();
    let output = db.query_with_params(query, &file(&first)).unwrap();
    assert_eq!(column(&output, "value"), [string("a"), string("b")]);
    let output = db.query_with_params(query, &file(&second)).unwrap();
    assert_eq!(
        column(&output, "value"),
        [string("x"), string("y"), string("z")]
    );
    // A cached plan never retains file contents: rewriting the file changes
    // the result of an identical query and parameter.
    dir.write("first.csv", "c\n");
    let output = db.query_with_params(query, &file(&first)).unwrap();
    assert_eq!(column(&output, "value"), [string("c")]);
    let after = db.plan_cache_stats().unwrap();
    assert!(after.hits > before.hits, "{before:?} -> {after:?}");
}

#[test]
fn oversized_imports_fail_closed_without_partial_writes() {
    let dir = ImportDir::new("budget");
    let path = dir.write("persons.csv", PERSONS);
    let mut config = dir.config();
    config.mutation_limits.max_operations = std::num::NonZeroUsize::new(2).unwrap();
    let mut db = Database::new_with_config(config);
    let error = db
        .query_with_params(CREATE_PERSONS, &file(&path))
        .unwrap_err();
    assert!(
        error.to_string().contains("max_mutation_operations 2"),
        "{error}"
    );
    assert_eq!(count(&mut db, "MATCH (p:Person) RETURN count(p) AS c"), 0);

    let mut config = dir.config();
    config.csv_import_limits.max_record_bytes = 8;
    let mut db = Database::new_with_config(config);
    let error = db
        .query_with_params(CREATE_PERSONS, &file(&path))
        .unwrap_err();
    assert!(error.to_string().contains("max_record_bytes 8"), "{error}");
    assert_eq!(count(&mut db, "MATCH (p:Person) RETURN count(p) AS c"), 0);

    let mut config = dir.config();
    config.csv_import_limits.max_file_bytes = 16;
    let mut db = Database::new_with_config(config);
    let error = db
        .query_with_params(
            "LOAD CSV FROM $f AS line RETURN count(*) AS c",
            &file(&path),
        )
        .unwrap_err();
    assert!(error.to_string().contains("max_file_bytes 16"), "{error}");

    let mut config = dir.config();
    config.max_read_result_rows = Some(2);
    let mut db = Database::new_with_config(config);
    let error = db
        .query_with_params("LOAD CSV FROM $f AS line RETURN line", &file(&path))
        .unwrap_err();
    assert!(error.to_string().contains('2'), "{error}");
    // Aggregation consumes every record without returning them.
    assert_eq!(
        db.query_with_params(
            "LOAD CSV FROM $f AS line RETURN count(*) AS c",
            &file(&path)
        )
        .unwrap()
        .rows[0]["c"],
        Value::Int(4)
    );

    let invalid = dir.write("invalid.csv", b"ok\nbad\xFF\n");
    let error = db
        .query_with_params(
            "LOAD CSV FROM $f AS line RETURN count(*) AS c",
            &file(&invalid),
        )
        .unwrap_err();
    assert!(error.to_string().contains("not valid UTF-8"), "{error}");
}

#[test]
fn explicit_transactions_stage_and_roll_back_imports() {
    let dir = ImportDir::new("transaction");
    let path = dir.write("persons.csv", PERSONS);
    let mut db = dir.database();
    let mut transaction = db.begin_transaction().unwrap();
    transaction
        .query_with_params(CREATE_PERSONS, &file(&path))
        .unwrap();
    let staged = transaction
        .query("MATCH (p:Person) RETURN count(p) AS c")
        .unwrap();
    assert_eq!(staged.rows[0]["c"], Value::Int(3));
    transaction.rollback();
    assert_eq!(count(&mut db, "MATCH (p:Person) RETURN count(p) AS c"), 0);

    let mut transaction = db.begin_transaction().unwrap();
    transaction
        .query_with_params(CREATE_PERSONS, &file(&path))
        .unwrap();
    transaction.commit().unwrap();
    assert_eq!(count(&mut db, "MATCH (p:Person) RETURN count(p) AS c"), 3);
}

#[test]
fn unsupported_compositions_are_rejected_with_semantic_errors() {
    let dir = ImportDir::new("unsupported");
    let path = dir.write("persons.csv", PERSONS);
    let mut db = dir.database();
    for (query, message) in [
        (
            "MATCH (n:Person) LOAD CSV FROM $f AS line RETURN line",
            "only as the first clause",
        ),
        (
            "LOAD CSV WITH HEADERS FROM $f AS row WITH row WHERE row.id IS NOT NULL \
             CREATE (:Person {id: row.id})",
            "LOAD CSV mutations require exactly one following mutation clause",
        ),
        (
            "LOAD CSV WITH HEADERS FROM $f AS row \
             MATCH (a:Person {id: row.id}), (b:Person {id: row.id}) WHERE a.x = 1 \
             CREATE (a)-[:R]->(b)",
            "does not support WHERE",
        ),
        (
            "LOAD CSV WITH HEADERS FROM $f AS other CREATE (:Person {id: row.id})",
            "does not reference row variable 'other'",
        ),
        (
            "LOAD CSV FROM $f AS line FIELDTERMINATOR ';;' RETURN line",
            "FIELDTERMINATOR must be one ASCII character",
        ),
    ] {
        let error = db.query_with_params(query, &file(&path)).unwrap_err();
        assert!(error.to_string().contains(message), "{query}: {error}");
    }
    let error = db
        .query_with_params(
            "LOAD CSV FROM $f AS line RETURN line",
            &BTreeMap::from([("f".to_string(), Value::Int(1))]),
        )
        .unwrap_err();
    assert!(error.to_string().contains("must be a string"), "{error}");
}

#[test]
fn explain_reports_csv_operators_without_reading_the_file() {
    let dir = ImportDir::new("explain");
    let db = dir.database();
    let missing = file(&dir.root.join("missing.csv").to_string_lossy());
    let read = db
        .explain_query_with_params("LOAD CSV FROM $f AS line RETURN line", &missing)
        .unwrap();
    assert!(
        format!("{read:?}").contains("LoadCsvExec source=$f"),
        "{read:?}"
    );
    let write = db
        .explain_query_with_params(CREATE_KNOWS, &missing)
        .unwrap();
    let text = format!("{write:?}");
    assert!(text.contains("LoadCsvMutationExec"), "{text}");
    assert!(text.contains("CreateMatchedRelationship"), "{text}");
}

#[test]
fn conversion_functions_follow_neo4j_semantics_outside_load_csv() {
    let mut db = Database::new();
    db.query_with_params(
        "CREATE (:T {i: toInteger($i), f: toFloat($f), b: toBoolean('false'), s: toString(12)})",
        &BTreeMap::from([
            ("i".to_string(), string(" 42 ")),
            ("f".to_string(), string("2.5")),
        ]),
    )
    .unwrap();
    let row = db
        .query(
            "MATCH (t:T) RETURN t.i AS i, t.f AS f, t.b AS b, t.s AS s, \
             toInteger('nope') AS bad, toInteger(t.missing) AS missing, \
             toInteger(t.f) AS truncated, toString(t.f) AS text, toFloat(t.i) AS float",
        )
        .unwrap()
        .rows[0]
        .clone();
    assert_eq!(row["i"], Value::Int(42));
    assert_eq!(row["f"], Value::Float(2.5));
    assert_eq!(row["b"], Value::Bool(false));
    assert_eq!(row["s"], string("12"));
    assert_eq!(row["bad"], Value::Null);
    assert_eq!(row["missing"], Value::Null);
    assert_eq!(row["truncated"], Value::Int(2));
    assert_eq!(row["text"], string("2.5"));
    assert_eq!(row["float"], Value::Float(42.0));
    let error = db
        .query("MATCH (t:T) RETURN toBoolean(t.f) AS invalid")
        .unwrap_err();
    assert!(error.to_string().contains("toBoolean()"), "{error}");
}

#[test]
fn csv_fields_compose_with_temporal_constructors_and_to_string() {
    let dir = ImportDir::new("temporal");
    let mut db = dir.database();
    let path = dir.write(
        "events.csv",
        "id,day,at\n1,2026-10-30,2026-10-30T12:34:56.789+01:00\n2,,2026-01-02T03:04:05Z\n",
    );
    let output = db
        .query_with_params(
            "LOAD CSV WITH HEADERS FROM $f AS row \
             WITH toInteger(row.id) AS id, date(row.day) AS day, datetime(row.at) AS at \
             RETURN id, day.year AS year, toString(day) AS day_text, toString(at) AS at_text \
             ORDER BY id",
            &file(&path),
        )
        .unwrap();
    assert_eq!(column(&output, "year"), [Value::Int(2026), Value::Null]);
    assert_eq!(
        column(&output, "day_text"),
        [string("2026-10-30"), Value::Null]
    );
    assert_eq!(
        column(&output, "at_text"),
        [
            string("2026-10-30T12:34:56.789+01:00"),
            string("2026-01-02T03:04:05Z")
        ]
    );

    db.query("CREATE (:E {day: date('2026-10-30'), span: duration('P1Y2M3DT5H')})")
        .unwrap();
    let row = db
        .query("MATCH (e:E) RETURN toString(e.day) AS day, toString(e.span) AS span")
        .unwrap()
        .rows[0]
        .clone();
    assert_eq!(row["day"], string("2026-10-30"));
    assert_eq!(row["span"], string("P1Y2M3DT5H"));
    let error = db
        .query("MATCH (e:E) RETURN toInteger(e.day) AS invalid")
        .unwrap_err();
    assert!(
        error.to_string().contains("cannot convert a DATE value"),
        "{error}"
    );
    // Write property values evaluate temporal constructors per record with
    // openCypher NULL omission on CREATE.
    db.query_with_params(
        "LOAD CSV WITH HEADERS FROM $f AS row \
         CREATE (:W {id: toInteger(row.id), day: date(row.day), at: datetime(row.at)})",
        &file(&path),
    )
    .unwrap();
    let written = db
        .query("MATCH (w:W) RETURN w.id AS id, w.day AS day, w.at AS at ORDER BY id")
        .unwrap();
    assert_eq!(column(&written, "id"), [Value::Int(1), Value::Int(2)]);
    assert_eq!(
        column(&written, "day"),
        [
            Value::Date(hawdb_core::temporal::parse_date("2026-10-30").unwrap()),
            Value::Null
        ]
    );
    assert_eq!(
        column(&written, "at"),
        [
            Value::DateTime(
                hawdb_core::temporal::parse_datetime("2026-10-30T12:34:56.789+01:00").unwrap()
            ),
            Value::DateTime(hawdb_core::temporal::parse_datetime("2026-01-02T03:04:05Z").unwrap()),
        ]
    );
}

#[test]
fn load_csv_and_unwind_writes_evaluate_temporal_constructors_maps_and_clocks() {
    use hawdb_core::temporal;

    let dir = ImportDir::new("temporal-writes");
    let mut db = dir.database();
    db.query("CREATE NODE TABLE Event").unwrap();
    db.query("CREATE PROPERTY ON NODE TABLE Event(day_text) TYPE STRING DEFAULT 'none'")
        .unwrap();

    // 1. LOAD CSV WITH HEADERS: date/datetime/localdatetime/localtime/duration,
    //    map constructors over toInteger(row.*), epoch millis, truncate, duration.between,
    //    and NULL omission triggering declared property DEFAULT.
    let events_csv = dir.write(
        "events.csv",
        "id|day|at|ldt|lt|dur|y|m|d|ms|tz\n\
         1|2026-10-30|2026-10-30T12:34:56+01:00|2026-10-30T08:00:00|08:15:30|P1Y2M|2025|3|9|1793361600000|+02:00\n\
         2||2026-01-02T03:04:05Z|2026-01-02T03:04:05|03:04:05|P5D|2024|12|31|0|-05:00\n",
    );
    let pinned = temporal::parse_datetime("2026-10-30T12:00:00Z").unwrap();
    temporal::with_statement_clock(pinned, || {
        db.query_with_params(
            "LOAD CSV WITH HEADERS FROM $f AS row FIELDTERMINATOR '|' \
             CREATE (:Event { \
                 id: toInteger(row.id), \
                 day: date(row.day), \
                 at: datetime(row.at), \
                 ldt: localdatetime(row.ldt), \
                 lt: localtime(row.lt), \
                 dur: duration(row.dur), \
                 built: date({year: toInteger(row.y), month: toInteger(row.m), day: toInteger(row.d)}), \
                 epoch: datetime.fromepochmillis(toInteger(row.ms)), \
                 month_start: date.truncate('month', date(row.day)), \
                 zoned_now: datetime({timezone: row.tz}), \
                 stmt_now: datetime(), \
                 day_text: toString(date(row.day)) \
             })",
            &file(&events_csv),
        )
        .unwrap()
    });
    let output = db
        .query(
            "MATCH (e:Event) \
             RETURN e.id AS id, e.day AS day, e.at AS at, e.ldt AS ldt, e.lt AS lt, \
                    e.dur AS dur, e.built AS built, e.epoch AS epoch, \
                    e.month_start AS month_start, e.zoned_now AS zoned_now, \
                    e.stmt_now AS stmt_now, e.day_text AS day_text \
             ORDER BY id",
        )
        .unwrap();
    assert_eq!(output.rows.len(), 2);
    assert_eq!(
        output.rows[0]["day"],
        Value::Date(temporal::parse_date("2026-10-30").unwrap())
    );
    // Row 2 had an empty `day`, so CREATE omitted `day` and `day_text`,
    // allowing the declared DEFAULT on `day_text` to apply.
    assert_eq!(output.rows[1]["day"], Value::Null);
    assert_eq!(
        output.rows[0]["built"],
        Value::Date(temporal::parse_date("2025-03-09").unwrap())
    );
    assert_eq!(
        output.rows[1]["built"],
        Value::Date(temporal::parse_date("2024-12-31").unwrap())
    );
    assert_eq!(
        output.rows[0]["epoch"],
        Value::DateTime(temporal::parse_datetime("2026-10-30T12:00:00Z").unwrap())
    );
    assert_eq!(
        output.rows[1]["epoch"],
        Value::DateTime(temporal::parse_datetime("1970-01-01T00:00:00Z").unwrap())
    );
    assert_eq!(
        output.rows[0]["month_start"],
        Value::Date(temporal::parse_date("2026-10-01").unwrap())
    );
    assert_eq!(output.rows[1]["month_start"], Value::Null);
    assert_eq!(output.rows[0]["day_text"], string("2026-10-30"));
    assert_eq!(output.rows[1]["day_text"], string("none"));
    // Both rows observe the exact same pinned statement clock.
    assert_eq!(
        output.rows[0]["zoned_now"],
        Value::DateTime(temporal::parse_datetime("2026-10-30T14:00:00+02:00").unwrap())
    );
    assert_eq!(
        output.rows[1]["zoned_now"],
        Value::DateTime(temporal::parse_datetime("2026-10-30T07:00:00-05:00").unwrap())
    );
    assert_eq!(
        output.rows[0]["stmt_now"],
        Value::DateTime(temporal::parse_datetime("2026-10-30T12:00:00Z").unwrap())
    );
    assert_eq!(output.rows[1]["stmt_now"], output.rows[0]["stmt_now"]);
    assert_eq!(
        output.rows[0]["ldt"],
        Value::LocalDateTime(temporal::parse_local_datetime("2026-10-30T08:00:00").unwrap())
    );
    assert_eq!(
        output.rows[0]["lt"],
        Value::LocalTime(temporal::parse_local_time("08:15:30").unwrap())
    );
    assert_eq!(
        output.rows[0]["dur"],
        Value::duration(temporal::parse_duration("P1Y2M").unwrap())
    );

    // 2. Headerless LOAD CSV with row indexes inside temporal constructors and MERGE ON CREATE SET.
    let list_csv = dir.write(
        "list_events.csv",
        "2026-10-30,1793361600000\n2026-10-31,1793448000000\n2026-10-30,0\n",
    );
    db.query_with_params(
        "LOAD CSV FROM $f AS line \
         MERGE (d:Day {on: date(line[0])}) \
         ON CREATE SET d.at = datetime({epochMillis: toInteger(line[1])})",
        &file(&list_csv),
    )
    .unwrap();
    let days = db
        .query("MATCH (d:Day) RETURN d.on AS on, d.at AS at ORDER BY on")
        .unwrap();
    assert_eq!(
        column(&days, "on"),
        [
            Value::Date(temporal::parse_date("2026-10-30").unwrap()),
            Value::Date(temporal::parse_date("2026-10-31").unwrap()),
        ]
    );
    assert_eq!(
        column(&days, "at"),
        [
            Value::DateTime(temporal::parse_datetime("2026-10-30T12:00:00Z").unwrap()),
            Value::DateTime(temporal::parse_datetime("2026-10-31T12:00:00Z").unwrap()),
        ]
    );

    // 3. LOAD CSV matched relationship CREATE using temporal endpoints and relationship properties.
    //    Row with empty source day resolves to NULL and creates no relationship.
    let rel_csv = dir.write(
        "links.csv",
        "src,dst,at\n2026-10-30,2026-10-31,2026-10-30T18:00:00Z\n,2026-10-31,2026-10-30T19:00:00Z\n",
    );
    db.query_with_params(
        "LOAD CSV WITH HEADERS FROM $f AS row \
         MATCH (a:Day {on: date(row.src)}), (b:Day {on: date(row.dst)}) \
         CREATE (a)-[:NEXT {at: datetime(row.at), gap: duration.between(date(row.src), date(row.dst))}]->(b)",
        &file(&rel_csv),
    )
    .unwrap();
    let rels = db
        .query(
            "MATCH (a:Day)-[r:NEXT]->(b:Day) RETURN a.on AS a, b.on AS b, r.at AS at, r.gap AS gap",
        )
        .unwrap();
    assert_eq!(rels.rows.len(), 1);
    assert_eq!(
        rels.rows[0]["at"],
        Value::DateTime(temporal::parse_datetime("2026-10-30T18:00:00Z").unwrap())
    );
    assert_eq!(
        rels.rows[0]["gap"],
        Value::duration(temporal::parse_duration("P1D").unwrap())
    );

    // 4. MERGE refuses NULL temporal match property; invalid temporal value fails atomically.
    let null_merge_csv = dir.write("null_merge.csv", "id,day\n1,2026-11-01\n2,\n");
    let error = db
        .query_with_params(
            "LOAD CSV WITH HEADERS FROM $f AS row MERGE (:Day {on: date(row.day)})",
            &file(&null_merge_csv),
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("NULL value for property 'on'"),
        "{error}"
    );
    assert_eq!(count(&mut db, "MATCH (d:Day) RETURN count(d) AS c"), 2);

    let bad_csv = dir.write("bad_dates.csv", "day\n2026-11-01\nnot-a-date\n");
    let error = db
        .query_with_params(
            "LOAD CSV WITH HEADERS FROM $f AS row CREATE (:BadBatch {on: date(row.day)})",
            &file(&bad_csv),
        )
        .unwrap_err();
    assert!(matches!(error, HawDBError::Execution(_)), "{error:?}");
    assert_eq!(count(&mut db, "MATCH (b:BadBatch) RETURN count(b) AS c"), 0);

    // 5. UNWIND CREATE / MERGE / MATCH ... WHERE ... MERGE / SET with temporal constructors.
    let rows = Value::List(vec![
        Value::Map(BTreeMap::from([
            ("id".to_string(), Value::Int(1)),
            ("ts".to_string(), string("2026-10-30T12:00:00Z")),
            ("y".to_string(), string("2026")),
            ("m".to_string(), Value::Int(10)),
            ("d".to_string(), Value::Int(30)),
        ])),
        Value::Map(BTreeMap::from([
            ("id".to_string(), Value::Int(2)),
            ("ts".to_string(), Value::Null),
            ("y".to_string(), string("2026")),
            ("m".to_string(), Value::Int(10)),
            ("d".to_string(), Value::Int(31)),
        ])),
    ]);
    db.query_with_params(
        "UNWIND $rows AS row \
         CREATE (:UnwindEvent { \
             id: row.id, \
             at: datetime(row.ts), \
             day: date({year: toInteger(row.y), month: row.m, day: row.d}) \
         })",
        &BTreeMap::from([("rows".to_string(), rows.clone())]),
    )
    .unwrap();
    let unwound = db
        .query("MATCH (e:UnwindEvent) RETURN e.id AS id, e.at AS at, e.day AS day ORDER BY id")
        .unwrap();
    assert_eq!(
        column(&unwound, "at"),
        [
            Value::DateTime(temporal::parse_datetime("2026-10-30T12:00:00Z").unwrap()),
            Value::Null,
        ]
    );
    assert_eq!(
        column(&unwound, "day"),
        [
            Value::Date(temporal::parse_date("2026-10-30").unwrap()),
            Value::Date(temporal::parse_date("2026-10-31").unwrap()),
        ]
    );

    // Invalid UNWIND row fails atomically with zero writes.
    let bad_rows = Value::List(vec![
        Value::Map(BTreeMap::from([(
            "ts".to_string(),
            string("2026-10-30T12:00:00Z"),
        )])),
        Value::Map(BTreeMap::from([("ts".to_string(), string("invalid"))])),
    ]);
    let error = db
        .query_with_params(
            "UNWIND $rows AS row CREATE (:BadUnwind {at: datetime(row.ts)})",
            &BTreeMap::from([("rows".to_string(), bad_rows)]),
        )
        .unwrap_err();
    assert!(matches!(error, HawDBError::Execution(_)), "{error:?}");
    assert_eq!(
        count(&mut db, "MATCH (b:BadUnwind) RETURN count(b) AS c"),
        0
    );

    // UNWIND relationship MERGE with temporal constructors in WHERE and ON CREATE SET.
    let merge_rows = Value::List(vec![Value::Map(BTreeMap::from([
        ("a".to_string(), string("2026-10-30")),
        ("b".to_string(), string("2026-10-31")),
        ("at".to_string(), string("2026-10-30T20:00:00Z")),
    ]))]);
    db.query_with_params(
        "UNWIND $rows AS row \
         MATCH (a:UnwindEvent), (b:UnwindEvent) \
         WHERE a.day = date(row.a) AND b.day = date(row.b) \
         MERGE (a)-[r:AFTER]->(b) \
         ON CREATE SET r.at = datetime(row.at)",
        &BTreeMap::from([("rows".to_string(), merge_rows)]),
    )
    .unwrap();
    let after = db
        .query("MATCH (a:UnwindEvent)-[r:AFTER]->(b:UnwindEvent) RETURN a.id AS a, b.id AS b, r.at AS at")
        .unwrap();
    assert_eq!(after.rows.len(), 1);
    assert_eq!(after.rows[0]["a"], Value::Int(1));
    assert_eq!(after.rows[0]["b"], Value::Int(2));
    assert_eq!(
        after.rows[0]["at"],
        Value::DateTime(temporal::parse_datetime("2026-10-30T20:00:00Z").unwrap())
    );

    // SET and LOAD CSV WITH ... WHERE temporal filters also work end to end.
    db.query_with_params(
        "UNWIND $rows AS row \
         MATCH (e:UnwindEvent) WHERE e.id = row.id \
         SET e.updated = date({year: toInteger(row.y), month: row.m, day: row.d})",
        &BTreeMap::from([("rows".to_string(), rows)]),
    )
    .unwrap();
    let updated = db
        .query("MATCH (e:UnwindEvent) RETURN e.updated AS updated ORDER BY e.id")
        .unwrap();
    assert_eq!(
        column(&updated, "updated"),
        [
            Value::Date(temporal::parse_date("2026-10-30").unwrap()),
            Value::Date(temporal::parse_date("2026-10-31").unwrap()),
        ]
    );

    let filtered = db
        .query_with_params(
            "LOAD CSV WITH HEADERS FROM $f AS row FIELDTERMINATOR '|' \
             WITH row WHERE date({year: toInteger(row.y), month: toInteger(row.m), day: toInteger(row.d)}) >= date('2025-01-01') \
             RETURN toInteger(row.id) AS id",
            &file(&events_csv),
        )
        .unwrap();
    assert_eq!(column(&filtered, "id"), [Value::Int(1)]);

    // Explicit transaction staging preserves the statement clock and rolls back cleanly.
    let mut tx = db.begin_transaction().unwrap();
    temporal::with_statement_clock(pinned, || {
        tx.query_with_params(
            "LOAD CSV WITH HEADERS FROM $f AS row FIELDTERMINATOR '|' \
             CREATE (:TxEvent {id: toInteger(row.id), zoned: datetime({timezone: row.tz})})",
            &file(&events_csv),
        )
        .unwrap()
    });
    let tx_rows = tx
        .query("MATCH (t:TxEvent) RETURN t.zoned AS zoned ORDER BY t.id")
        .unwrap();
    assert_eq!(
        column(&tx_rows, "zoned"),
        [
            Value::DateTime(temporal::parse_datetime("2026-10-30T14:00:00+02:00").unwrap()),
            Value::DateTime(temporal::parse_datetime("2026-10-30T07:00:00-05:00").unwrap()),
        ]
    );
    tx.rollback();
    assert_eq!(count(&mut db, "MATCH (t:TxEvent) RETURN count(t) AS c"), 0);

    // Edge cases: empty CSV (header only), missing CSV column, row/list kind mismatches,
    // 2-arg datetime.fromepoch with conversions, scalar UNWIND row inside WHERE/ON CREATE SET,
    // map constructor inside relationship MERGE WHERE, and direct SET n.day = date(n.raw).
    let empty_csv = dir.write("empty_dates.csv", "day\n");
    db.query_with_params(
        "LOAD CSV WITH HEADERS FROM $f AS row CREATE (:EmptyDate {day: date(row.day)})",
        &file(&empty_csv),
    )
    .unwrap();
    assert_eq!(
        count(&mut db, "MATCH (e:EmptyDate) RETURN count(e) AS c"),
        0
    );

    let missing_col_csv = dir.write("missing_col.csv", "id,s,ns\n1,1793361600,500\n");
    db.query_with_params(
        "LOAD CSV WITH HEADERS FROM $f AS row \
         CREATE (:EpochNode { \
             id: toInteger(row.id), \
             missing_day: date(row.no_such_col), \
             at: datetime.fromepoch(toInteger(row.s), toInteger(row.ns)) \
         })",
        &file(&missing_col_csv),
    )
    .unwrap();
    let epoch_row = db
        .query("MATCH (e:EpochNode) RETURN e.missing_day AS missing_day, e.at AS at")
        .unwrap();
    assert_eq!(epoch_row.rows[0]["missing_day"], Value::Null);
    assert_eq!(
        epoch_row.rows[0]["at"],
        Value::DateTime(temporal::parse_datetime("2026-10-30T12:00:00.000000500Z").unwrap())
    );

    let error = db
        .query_with_params(
            "LOAD CSV FROM $f AS line CREATE (:Mismatch {day: date(line.day)})",
            &file(&list_csv),
        )
        .unwrap_err();
    assert!(error.to_string().contains("must be a map"), "{error}");
    let error = db
        .query_with_params(
            "LOAD CSV WITH HEADERS FROM $f AS row CREATE (:Mismatch {day: date(row[0])})",
            &file(&events_csv),
        )
        .unwrap_err();
    assert!(error.to_string().contains("must be a list"), "{error}");
    assert_eq!(count(&mut db, "MATCH (m:Mismatch) RETURN count(m) AS c"), 0);

    db.query("CREATE (:RawDate {id: 1, raw: '2026-10-30'})")
        .unwrap();
    db.query("MATCH (n:RawDate) SET n.day = date(n.raw)")
        .unwrap();
    let raw_row = db.query("MATCH (n:RawDate) RETURN n.day AS day").unwrap();
    assert_eq!(
        raw_row.rows[0]["day"],
        Value::Date(temporal::parse_date("2026-10-30").unwrap())
    );

    db.query_with_params(
        "MATCH (r:RawDate {id: 1}) \
         UNWIND $days AS d \
         MATCH (e:UnwindEvent) WHERE e.day = date(d) \
         MERGE (r)-[l:MARKED]->(e) \
         ON CREATE SET l.recorded = date(d) \
         RETURN e.id AS id",
        &BTreeMap::from([(
            "days".to_string(),
            Value::List(vec![string("2026-10-30"), string("2026-10-31")]),
        )]),
    )
    .unwrap();
    let marked = db
        .query("MATCH (:RawDate)-[l:MARKED]->(e:UnwindEvent) RETURN e.id AS id, l.recorded AS recorded ORDER BY id")
        .unwrap();
    assert_eq!(column(&marked, "id"), [Value::Int(1), Value::Int(2)]);
    assert_eq!(
        column(&marked, "recorded"),
        [
            Value::Date(temporal::parse_date("2026-10-30").unwrap()),
            Value::Date(temporal::parse_date("2026-10-31").unwrap()),
        ]
    );

    db.query_with_params(
        "UNWIND $rows AS row \
         MATCH (a:UnwindEvent), (b:UnwindEvent) \
         WHERE a.day = date({year: toInteger(row.y), month: 10, day: 30}) \
           AND b.day = date({year: toInteger(row.y), month: 10, day: 31}) \
         MERGE (a)-[r:MAP_WHERE]->(b)",
        &BTreeMap::from([(
            "rows".to_string(),
            Value::List(vec![Value::Map(BTreeMap::from([(
                "y".to_string(),
                string("2026"),
            )]))]),
        )]),
    )
    .unwrap();
    assert_eq!(
        count(
            &mut db,
            "MATCH (:UnwindEvent)-[r:MAP_WHERE]->(:UnwindEvent) RETURN count(r) AS c"
        ),
        1
    );
}

#[test]
fn unwind_rows_share_the_matched_relationship_mutation() {
    let mut db = Database::new();
    for id in 1..=3 {
        db.query(&format!("CREATE (:Person {{id: {id}}})")).unwrap();
    }
    let edge = |src: i64, dst: i64| {
        Value::Map(BTreeMap::from([
            ("src".to_string(), Value::Int(src)),
            ("dst".to_string(), Value::Int(dst)),
        ]))
    };
    db.query_with_params(
        "UNWIND $rows AS r MATCH (a:Person {id: r.src}), (b:Person {id: r.dst}) \
         CREATE (a)-[:KNOWS {since: toString(r.src)}]->(b)",
        &BTreeMap::from([(
            "rows".to_string(),
            Value::List(vec![edge(1, 2), edge(2, 3), edge(3, 9)]),
        )]),
    )
    .unwrap();
    let edges = db
        .query(
            "MATCH (a:Person)-[k:KNOWS]->(b:Person) \
             RETURN a.id AS src, b.id AS dst, k.since AS since ORDER BY src",
        )
        .unwrap();
    assert_eq!(column(&edges, "src"), [1, 2].map(Value::Int));
    assert_eq!(column(&edges, "dst"), [2, 3].map(Value::Int));
    assert_eq!(column(&edges, "since"), [string("1"), string("2")]);
}

#[test]
fn persistent_imports_respect_wal_batch_limits_atomically() {
    let dir = ImportDir::new("wal");
    let path = dir.write("persons.csv", PERSONS);
    let database_path = dir.base.join("db");
    let config = DatabaseConfig {
        max_wal_batch_operations: Some(2),
        ..dir.config()
    };
    {
        let mut db = Database::open_with_config(&database_path, config.clone()).unwrap();
        let error = db
            .query_with_params(CREATE_PERSONS, &file(&path))
            .unwrap_err();
        assert!(
            error.to_string().contains("max_wal_batch_operations=2"),
            "{error}"
        );
        assert_eq!(count(&mut db, "MATCH (p:Person) RETURN count(p) AS c"), 0);
    }
    let mut db = Database::open_with_config(&database_path, dir.config()).unwrap();
    assert_eq!(count(&mut db, "MATCH (p:Person) RETURN count(p) AS c"), 0);
    db.query_with_params(CREATE_PERSONS, &file(&path)).unwrap();
    drop(db);
    let mut db = Database::open_with_config(&database_path, dir.config()).unwrap();
    assert_eq!(count(&mut db, "MATCH (p:Person) RETURN count(p) AS c"), 3);
}

/// `n` people with `id` 0..n, plus a second `id: 7`, as a CSV body.
fn people_csv(n: i64) -> String {
    let mut csv = String::from("id\n");
    for id in 0..n {
        csv.push_str(&format!("{id}\n"));
    }
    csv.push_str("7\n");
    csv
}

/// Edges `i -> (7i + 1) mod n`, a duplicate-endpoint row, a missing endpoint
/// and a NULL endpoint, with the number of relationships they create.
fn knows_csv(n: i64) -> (String, i64) {
    let mut csv = String::from("src,dst,w\n");
    let matches = |id: i64| match id {
        7 => 2,
        id if (0..n).contains(&id) => 1,
        _ => 0,
    };
    let mut expected = 0;
    for src in 0..n {
        let dst = (src * 7 + 1) % n;
        csv.push_str(&format!("{src},{dst},{src}\n"));
        expected += matches(src) * matches(dst);
    }
    csv.push_str(&format!("7,7,-1\n1,{},-2\n,2,-3\n", n + 5));
    expected += 4;
    (csv, expected)
}

const LOAD_KNOWS: &str = "LOAD CSV WITH HEADERS FROM $f AS row \
     MATCH (a:Person {id: toInteger(row.src)}), (b:Person {id: toInteger(row.dst)}) \
     CREATE (a)-[:KNOWS {w: toInteger(row.w)}]->(b)";
const LOAD_PEOPLE: &str =
    "LOAD CSV WITH HEADERS FROM $f AS row CREATE (:Person {id: toInteger(row.id)})";

fn knows_count(db: &mut Database) -> i64 {
    count(
        db,
        "MATCH (:Person)-[k:KNOWS]->(:Person) RETURN count(k) AS c",
    )
}

#[cfg(feature = "test-support")]
#[test]
fn relationship_loads_resolve_endpoints_before_the_write_guard() {
    const PEOPLE: i64 = 3_000;
    let dir = ImportDir::new("endpoints");
    let people = dir.write("people.csv", people_csv(PEOPLE));
    let (knows, expected) = knows_csv(PEOPLE);
    let knows = dir.write("knows.csv", knows);
    for indexed in [false, true] {
        let mut db = dir.database();
        if indexed {
            db.query("CREATE INDEX ON :Person(id)").unwrap();
        }
        db.query_with_params(LOAD_PEOPLE, &file(&people)).unwrap();
        // The counter observes the per-request scan a property filter needs
        // without an index; an indexed property seeks instead.
        let scans = hawdb_storage::store::matched_node_label_scans_for_test();
        let seeks = mutation_target_index_seeks(&db);
        db.query("MATCH (a:Person {id: 1}), (b:Person {id: 2}) CREATE (a)-[:SEED]->(b)")
            .unwrap();
        if indexed {
            assert_eq!(
                hawdb_storage::store::matched_node_label_scans_for_test(),
                scans
            );
            assert!(mutation_target_index_seeks(&db) > seeks);
        } else {
            assert!(hawdb_storage::store::matched_node_label_scans_for_test() > scans);
        }

        let scans = hawdb_storage::store::matched_node_label_scans_for_test();
        db.query_with_params(LOAD_KNOWS, &file(&knows)).unwrap();
        // The commit resolved every endpoint by internal id: no label scan
        // per row and endpoint under the write guard.
        assert_eq!(
            hawdb_storage::store::matched_node_label_scans_for_test(),
            scans
        );
        assert_eq!(knows_count(&mut db), expected, "indexed={indexed}");
        let weights = db
            .query(
                "MATCH (a:Person {id: 7})-[k:KNOWS]->(b:Person {id: 7}) \
                 RETURN k.w AS w ORDER BY w",
            )
            .unwrap();
        // The duplicate `id: 7` keeps the Cartesian product: 2 x 2 pairs.
        assert_eq!(column(&weights, "w"), [-1, -1, -1, -1].map(Value::Int));

        // The same form fed by UNWIND takes the same path.
        let rows = (0..PEOPLE)
            .map(|src| {
                Value::Map(BTreeMap::from([
                    ("src".to_string(), Value::Int(src)),
                    ("dst".to_string(), Value::Int((src + 1) % PEOPLE)),
                ]))
            })
            .collect();
        let scans = hawdb_storage::store::matched_node_label_scans_for_test();
        db.query_with_params(
            "UNWIND $rows AS r MATCH (a:Person {id: r.src}), (b:Person {id: r.dst}) \
             CREATE (a)-[:NEXT]->(b)",
            &BTreeMap::from([("rows".to_string(), Value::List(rows))]),
        )
        .unwrap();
        assert_eq!(
            hawdb_storage::store::matched_node_label_scans_for_test(),
            scans
        );
        // Rows touching `id: 7` match both copies.
        assert_eq!(
            count(
                &mut db,
                "MATCH (:Person)-[n:NEXT]->(:Person) RETURN count(n) AS c"
            ),
            PEOPLE + 2
        );
    }
}

#[cfg(feature = "test-support")]
#[test]
fn unwind_relationship_create_and_merge_resolve_endpoints_on_every_path() {
    const PEOPLE: i64 = 200;
    let rows = Value::List(
        (0..PEOPLE)
            .map(|src| {
                Value::Map(BTreeMap::from([
                    ("src".to_string(), Value::Int(src)),
                    ("dst".to_string(), Value::Int((src + 1) % PEOPLE)),
                ]))
            })
            .collect(),
    );
    let parameters = BTreeMap::from([("rows".to_string(), rows)]);
    let create = "UNWIND $rows AS r MATCH (a:Person {id: r.src}), (b:Person {id: r.dst}) \
         CREATE (a)-[:NEXT]->(b)";
    let merge = "UNWIND $rows AS r MATCH (a:Person {id: r.src}), (b:Person {id: r.dst}) \
         MERGE (a)-[:LINK]->(b)";
    for explicit in [false, true] {
        let mut db = Database::new();
        db.query_with_params(
            "UNWIND $ids AS i CREATE (:Person {id: i.id})",
            &BTreeMap::from([(
                "ids".to_string(),
                Value::List(
                    (0..PEOPLE)
                        .map(|id| Value::Map(BTreeMap::from([("id".to_string(), Value::Int(id))])))
                        .collect(),
                ),
            )]),
        )
        .unwrap();
        // CREATE goes through the statement-level CREATE resolver and MERGE
        // through the relationship MERGE resolver; either one missing would
        // fall back to a label scan per row and endpoint under the guard.
        let scans = hawdb_storage::store::matched_node_label_scans_for_test();
        if explicit {
            let mut transaction = db.begin_transaction().unwrap();
            for query in [create, merge, merge] {
                transaction.query_with_params(query, &parameters).unwrap();
            }
            transaction.commit().unwrap();
        } else {
            for query in [create, merge, merge] {
                db.query_with_params(query, &parameters).unwrap();
            }
        }
        assert_eq!(
            hawdb_storage::store::matched_node_label_scans_for_test(),
            scans,
            "explicit={explicit}"
        );
        for rel in ["NEXT", "LINK"] {
            assert_eq!(
                count(
                    &mut db,
                    &format!("MATCH (:Person)-[r:{rel}]->(:Person) RETURN count(r) AS c")
                ),
                PEOPLE,
                "explicit={explicit} {rel}"
            );
        }
    }
}

#[test]
fn relationship_loads_see_nodes_staged_earlier_in_the_transaction() {
    let dir = ImportDir::new("pending");
    let people = dir.write("people.csv", people_csv(50));
    let (knows, expected) = knows_csv(50);
    let knows = dir.write("knows.csv", knows);
    let mut db = dir.database();
    let mut transaction = db.begin_transaction().unwrap();
    transaction
        .query_with_params(LOAD_PEOPLE, &file(&people))
        .unwrap();
    transaction
        .query_with_params(LOAD_KNOWS, &file(&knows))
        .unwrap();
    transaction
        .query_with_params(
            "UNWIND $rows AS r MATCH (a:Person {id: r.src}), (b:Person {id: r.dst}) \
             CREATE (a)-[:NEXT]->(b)",
            &BTreeMap::from([(
                "rows".to_string(),
                Value::List(vec![Value::Map(BTreeMap::from([
                    ("src".to_string(), Value::Int(7)),
                    ("dst".to_string(), Value::Int(8)),
                ]))]),
            )]),
        )
        .unwrap();
    let staged = transaction
        .query("MATCH (:Person)-[k:KNOWS]->(:Person) RETURN count(k) AS c")
        .unwrap();
    assert_eq!(staged.rows[0]["c"], Value::Int(expected));
    transaction.commit().unwrap();
    assert_eq!(knows_count(&mut db), expected);
    assert_eq!(
        count(
            &mut db,
            "MATCH (:Person)-[n:NEXT]->(:Person) RETURN count(n) AS c"
        ),
        2
    );
}

#[test]
fn staged_imports_are_charged_to_the_query_memory_budget() {
    let dir = ImportDir::new("ledger");
    let people = dir.write("people.csv", people_csv(3_000));
    let mut config = dir.config();
    config.execution_memory.query_memory_bytes = std::num::NonZeroUsize::new(256 * 1024).unwrap();
    let mut db = Database::new_with_config(config);
    let error = db
        .query_with_params(LOAD_PEOPLE, &file(&people))
        .unwrap_err();
    assert!(
        matches!(error, HawDBError::ResourceBudgetExceeded(_)),
        "{error:?}"
    );
    assert!(
        error.to_string().contains("staged graph mutations"),
        "{error}"
    );
    assert_eq!(count(&mut db, "MATCH (p:Person) RETURN count(p) AS c"), 0);
    let small = dir.write("small.csv", people_csv(20));
    db.query_with_params(LOAD_PEOPLE, &file(&small)).unwrap();
    assert_eq!(count(&mut db, "MATCH (p:Person) RETURN count(p) AS c"), 21);
}

#[test]
fn fan_out_beyond_the_affected_row_limit_fails_before_the_commit() {
    const PEOPLE: usize = 60;
    let dir = ImportDir::new("fan-out");
    let countries = dir.write("countries.csv", "c\nnl\nnl\nnl\n");
    let mut config = dir.config();
    config.mutation_limits.max_affected_rows = std::num::NonZeroUsize::new(100).unwrap();
    let mut db = Database::new_with_config(config);
    db.query_with_params(
        "UNWIND $people AS p CREATE (:Person {id: p.id, country: p.country})",
        &BTreeMap::from([(
            "people".to_string(),
            Value::List(
                (0..PEOPLE as i64)
                    .map(|id| {
                        Value::Map(BTreeMap::from([
                            ("id".to_string(), Value::Int(id)),
                            ("country".to_string(), string("nl")),
                        ]))
                    })
                    .collect(),
            ),
        )]),
    )
    .unwrap();
    db.query("CREATE (:Country {code: 'nl'})").unwrap();
    let epoch = db.commit_epoch().unwrap();
    // Every row pairs all 60 people with the country: the second row would
    // exceed the 100 affected rows the commit admits.
    let load = "LOAD CSV WITH HEADERS FROM $f AS row \
         MATCH (p:Person {country: row.c}), (c:Country {code: row.c}) \
         CREATE (p)-[:IN]->(c)";
    let unwind = "UNWIND $rows AS row \
         MATCH (p:Person {country: row.c}), (c:Country {code: row.c}) \
         CREATE (p)-[:IN]->(c)";
    let rows = BTreeMap::from([(
        "rows".to_string(),
        Value::List(vec![
            Value::Map(BTreeMap::from([(
                "c".to_string(),
                string("nl")
            )]));
            3
        ]),
    )]);
    for (query, parameters) in [(load, file(&countries)), (unwind, rows)] {
        let error = db.query_with_params(query, &parameters).unwrap_err();
        assert!(matches!(error, HawDBError::Execution(_)), "{error:?}");
        assert!(
            error
                .to_string()
                .contains("mutation would exceed max_mutation_affected_rows"),
            "{error}"
        );
        assert_eq!(db.commit_epoch().unwrap(), epoch);
        assert_eq!(
            count(&mut db, "MATCH ()-[r:IN]->() RETURN count(r) AS c"),
            0
        );
    }
    let one = dir.write("one.csv", "c\nnl\n");
    db.query_with_params(load, &file(&one)).unwrap();
    assert_eq!(
        count(&mut db, "MATCH ()-[r:IN]->() RETURN count(r) AS c"),
        PEOPLE as i64
    );
}

#[test]
fn missing_sources_are_execution_errors_and_bad_locations_are_semantic() {
    let dir = ImportDir::new("classes");
    let mut db = dir.database();
    let query = "LOAD CSV FROM $f AS line RETURN line";
    for location in ["missing.csv", "file:///missing.csv"] {
        let error = db.query_with_params(query, &file(location)).unwrap_err();
        assert!(matches!(error, HawDBError::Execution(_)), "{error:?}");
        assert!(error.to_string().contains("cannot access"), "{error}");
        let error = db
            .query_with_params(CREATE_PERSONS, &file(location))
            .unwrap_err();
        assert!(matches!(error, HawDBError::Execution(_)), "{error:?}");
    }
    std::fs::create_dir(dir.root.join("folder")).unwrap();
    let error = db.query_with_params(query, &file("folder")).unwrap_err();
    assert!(matches!(error, HawDBError::Execution(_)), "{error:?}");
    assert!(error.to_string().contains("not a regular file"), "{error}");
    for location in [
        "../missing.csv",
        "https://example.com/a.csv",
        "file://host/a.csv",
    ] {
        let error = db.query_with_params(query, &file(location)).unwrap_err();
        assert!(
            matches!(error, HawDBError::Semantic(_)),
            "{location}: {error:?}"
        );
    }
    let error = Database::new()
        .query_with_params(query, &file("missing.csv"))
        .unwrap_err();
    assert!(matches!(error, HawDBError::Semantic(_)), "{error:?}");
}

#[cfg(unix)]
#[test]
fn fifo_sources_fail_without_blocking() {
    let dir = ImportDir::new("fifo");
    let fifo = dir.root.join("pipe.csv");
    let path = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
    // SAFETY: `path` is a valid NUL-terminated string for the duration of the call.
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
    let (sender, receiver) = std::sync::mpsc::channel();
    let config = dir.config();
    let location = fifo.to_str().unwrap().to_string();
    std::thread::spawn(move || {
        let mut db = Database::new_with_config(config);
        let read = db
            .query_with_params("LOAD CSV FROM $f AS line RETURN line", &file(&location))
            .map(|_| ());
        let write = db
            .query_with_params(CREATE_PERSONS, &file(&location))
            .map(|_| ());
        let _ = sender.send((read, write));
    });
    // Opening a FIFO for reading would block until a writer appeared.
    let (read, write) = receiver
        .recv_timeout(std::time::Duration::from_secs(30))
        .expect("LOAD CSV must refuse a FIFO without opening it");
    for result in [read, write] {
        let error = result.unwrap_err();
        assert!(matches!(error, HawDBError::Execution(_)), "{error:?}");
        assert!(error.to_string().contains("not a regular file"), "{error}");
    }
}

#[test]
fn created_rows_without_a_value_receive_declared_property_defaults() {
    let dir = ImportDir::new("defaults");
    let mut db = dir.database();
    db.query("CREATE NODE TABLE P").unwrap();
    db.query("CREATE PROPERTY ON NODE TABLE P(name) TYPE STRING DEFAULT 'anon'")
        .unwrap();
    db.query("CREATE PROPERTY ON NODE TABLE P(rank) TYPE INT DEFAULT 0")
        .unwrap();
    let path = dir.write("people.csv", "id,name\n1,\n2,Bo\n");
    // An empty field is NULL and CREATE omits NULL properties (openCypher),
    // so it gets the default; `row.rank` names a column the file lacks.
    db.query_with_params(
        "LOAD CSV WITH HEADERS FROM $f AS row \
         CREATE (:P {id: toInteger(row.id), name: row.name, rank: row.rank})",
        &file(&path),
    )
    .unwrap();
    let output = db
        .query("MATCH (p:P) RETURN p.name AS name, p.rank AS rank ORDER BY p.id")
        .unwrap();
    assert_eq!(column(&output, "name"), [string("anon"), string("Bo")]);
    assert_eq!(column(&output, "rank"), [Value::Int(0), Value::Int(0)]);
}

#[cfg(feature = "test-support")]
fn mutation_target_index_seeks(db: &Database) -> u64 {
    db.storage_residency_report()
        .unwrap()
        .graph_index_reads
        .mutation_target_index_seeks
}

#[test]
fn temporal_batch_writes_edge_cases_coalesce_case_bounds_reopen_and_concurrent() {
    use hawdb_core::temporal;
    use hawdb_executor::load_csv::CsvRows;
    use hawdb_executor::mutation::materialize_load_csv_mutations;
    use hawdb_executor::QueryMemoryLedger;
    use hawdb_storage::mutation::{GraphMutation, MutationLimits};

    let dir = ImportDir::new("temporal-edge-cases");
    let mut db = dir.database();

    // 1. Specialized reserved CASE fallback with `v_property_value` inside `v_temporal`.
    db.query("CREATE (:CaseNode {raw: '2026-10-30', y: '2025'})")
        .unwrap();
    let case_null = db
        .query(
            "MATCH (n:CaseNode) \
             RETURN CASE WHEN null.x IS NOT NULL THEN null.x ELSE date(toString(null.y)) END AS a, \
                    CASE WHEN null.x IS NOT NULL THEN null.x ELSE date(null[0]) END AS b, \
                    CASE WHEN null.x IS NOT NULL THEN null.x ELSE date(toString(n.raw)) END AS c, \
                    CASE WHEN null.x IS NOT NULL THEN null.x ELSE date({year: toInteger(n.y), month: 1, day: 1}) END AS d",
        )
        .unwrap();
    assert_eq!(case_null.rows[0]["a"], Value::Null);
    assert_eq!(case_null.rows[0]["b"], Value::Null);
    assert_eq!(
        case_null.rows[0]["c"],
        Value::Date(temporal::parse_date("2026-10-30").unwrap())
    );
    assert_eq!(
        case_null.rows[0]["d"],
        Value::Date(temporal::parse_date("2025-01-01").unwrap())
    );

    // 2. SET COALESCE with row-bound temporal constructor fallback (single-node and UNWIND).
    db.query("CREATE (:CoalesceDate {id: 1, raw: '2026-10-30', y: '2024'})")
        .unwrap();
    db.query(
        "CREATE (:CoalesceDate {id: 2, day: date('2025-05-05'), raw: '2026-10-30', y: '2024'})",
    )
    .unwrap();
    db.query("MATCH (n:CoalesceDate) SET n.day = COALESCE(n.day, date(n.raw))")
        .unwrap();
    db.query(
        "MATCH (n:CoalesceDate) SET n.built = COALESCE(n.built, date({year: toInteger(n.y), month: 1, day: 1}))",
    )
    .unwrap();
    db.query_with_params(
        "UNWIND $rows AS row \
         MATCH (n:CoalesceDate {id: row.id}) \
         SET n.fallback = COALESCE(n.fallback, date(row.d))",
        &BTreeMap::from([(
            "rows".to_string(),
            Value::List(vec![Value::Map(BTreeMap::from([
                ("id".to_string(), Value::Int(1)),
                ("d".to_string(), string("2026-11-01")),
            ]))]),
        )]),
    )
    .unwrap();
    let coalesced = db
        .query(
            "MATCH (n:CoalesceDate) \
             RETURN n.id AS id, n.day AS day, n.built AS built, n.fallback AS fallback \
             ORDER BY id",
        )
        .unwrap();
    assert_eq!(
        column(&coalesced, "day"),
        [
            Value::Date(temporal::parse_date("2026-10-30").unwrap()),
            Value::Date(temporal::parse_date("2025-05-05").unwrap()),
        ]
    );
    assert_eq!(
        column(&coalesced, "built"),
        [
            Value::Date(temporal::parse_date("2024-01-01").unwrap()),
            Value::Date(temporal::parse_date("2024-01-01").unwrap()),
        ]
    );
    assert_eq!(
        column(&coalesced, "fallback"),
        [
            Value::Date(temporal::parse_date("2026-11-01").unwrap()),
            Value::Null,
        ]
    );

    // 3. `date.bounds` / `datetime.bounds` write properties, unparseable `toInteger`
    //    inside map constructor rolling back atomically, and range-indexed DATE queries.
    db.query("CREATE NODE TABLE TypedEvent").unwrap();
    db.query("CREATE RANGE INDEX ON :TypedEvent(day)").unwrap();
    let bounds_csv = dir.write(
        "bounds.csv",
        "id,day,ts,tz\n\
         1,2026-10-30,2026-10-30T12:00:00Z,+02:00\n\
         2,2026-10-31,2026-10-31T00:00:00Z,UTC\n",
    );
    db.query_with_params(
        "LOAD CSV WITH HEADERS FROM $f AS row \
         CREATE (:TypedEvent { \
             id: toInteger(row.id), \
             day: date(row.day), \
             day_bounds: date.bounds(row.day), \
             dt_bounds: datetime.bounds(row.ts, row.tz) \
         })",
        &file(&bounds_csv),
    )
    .unwrap();
    let indexed = db
        .query(
            "MATCH (e:TypedEvent {day: date('2026-10-30')}) \
             RETURN e.id AS id, e.day_bounds AS db, e.dt_bounds AS dtb",
        )
        .unwrap();
    assert_eq!(indexed.rows.len(), 1);
    assert_eq!(indexed.rows[0]["id"], Value::Int(1));
    assert!(matches!(indexed.rows[0]["db"], Value::Map(_)));
    assert!(matches!(indexed.rows[0]["dtb"], Value::Map(_)));

    let bad_map_csv = dir.write("bad_map.csv", "id,y\n1,2026\n2,not-a-year\n");
    let err = db
        .query_with_params(
            "LOAD CSV WITH HEADERS FROM $f AS row \
             CREATE (:BadMapDate {id: toInteger(row.id), day: date({year: toInteger(row.y), month: 1, day: 1})})",
            &file(&bad_map_csv),
        )
        .unwrap_err();
    assert!(matches!(err, HawDBError::Execution(_)), "{err:?}");
    assert_eq!(
        count(&mut db, "MATCH (n:BadMapDate) RETURN count(n) AS c"),
        0
    );

    // 4. LOAD CSV read path with row-dependent temporal in MATCH pattern property
    //    executed twice with different files (exercising plan cache).
    let lookup1 = dir.write("lookup1.csv", "day\n2026-10-30\n");
    let lookup2 = dir.write("lookup2.csv", "day\n2026-10-31\n");
    let lookup_query = "LOAD CSV WITH HEADERS FROM $f AS row \
                        MATCH (e:TypedEvent {day: date(row.day)}) \
                        RETURN e.id AS id ORDER BY id";
    let first_lookup = db.query_with_params(lookup_query, &file(&lookup1)).unwrap();
    let second_lookup = db.query_with_params(lookup_query, &file(&lookup2)).unwrap();
    assert_eq!(column(&first_lookup, "id"), [Value::Int(1)]);
    assert_eq!(column(&second_lookup, "id"), [Value::Int(2)]);

    // 5. UNWIND relationship MERGE with negative index & reversed equality in WHERE,
    //    UNWIND relationship CREATE with WHERE, and UNWIND MATCH pattern property SET.
    db.query_with_params(
        "UNWIND $rows AS row \
         MATCH (a:TypedEvent), (b:TypedEvent) \
         WHERE a.day = date(row[0]) AND b.day = date(row[-1]) \
         MERGE (a)-[r:NEG_LINK]->(b)",
        &BTreeMap::from([(
            "rows".to_string(),
            Value::List(vec![Value::List(vec![
                string("2026-10-30"),
                string("2026-10-31"),
            ])]),
        )]),
    )
    .unwrap();
    assert_eq!(
        count(&mut db, "MATCH ()-[r:NEG_LINK]->() RETURN count(r) AS c"),
        1
    );

    db.query_with_params(
        "UNWIND $rows AS row \
         MATCH (a:TypedEvent), (b:TypedEvent) \
         WHERE date(row.a) = a.day AND date(row.b) = b.day \
         MERGE (a)-[r:REV_LINK]->(b)",
        &BTreeMap::from([(
            "rows".to_string(),
            Value::List(vec![Value::Map(BTreeMap::from([
                ("a".to_string(), string("2026-10-30")),
                ("b".to_string(), string("2026-10-31")),
            ]))]),
        )]),
    )
    .unwrap();
    assert_eq!(
        count(&mut db, "MATCH ()-[r:REV_LINK]->() RETURN count(r) AS c"),
        1
    );

    db.query_with_params(
        "UNWIND $rows AS row \
         MATCH (a:TypedEvent), (b:TypedEvent) \
         WHERE a.day = date(row.a) AND b.day = date(row.b) \
         CREATE (a)-[:WHERE_CREATE {at: datetime(row.ts)}]->(b)",
        &BTreeMap::from([(
            "rows".to_string(),
            Value::List(vec![Value::Map(BTreeMap::from([
                ("a".to_string(), string("2026-10-30")),
                ("b".to_string(), string("2026-10-31")),
                ("ts".to_string(), string("2026-10-30T12:00:00Z")),
            ]))]),
        )]),
    )
    .unwrap();
    assert_eq!(
        count(
            &mut db,
            "MATCH ()-[r:WHERE_CREATE]->() RETURN count(r) AS c"
        ),
        1
    );

    db.query_with_params(
        "UNWIND $rows AS row \
         MATCH (e:TypedEvent {day: date(row.day)}) \
         SET e.updated = datetime(row.ts)",
        &BTreeMap::from([(
            "rows".to_string(),
            Value::List(vec![Value::Map(BTreeMap::from([
                ("day".to_string(), string("2026-10-30")),
                ("ts".to_string(), string("2026-10-30T18:00:00Z")),
            ]))]),
        )]),
    )
    .unwrap();
    let updated = db
        .query("MATCH (e:TypedEvent {id: 1}) RETURN e.updated AS u")
        .unwrap();
    assert_eq!(
        updated.rows[0]["u"],
        Value::DateTime(temporal::parse_datetime("2026-10-30T18:00:00Z").unwrap())
    );

    // 6. Backtick-quoted row variable with index in LOAD CSV write (CREATE + MERGE ON CREATE SET).
    let quoted_csv = dir.write("quoted.csv", "2026-10-30,2025,1793361600000\n");
    db.query_with_params(
        "LOAD CSV FROM $f AS `line` \
         CREATE (:QuotedWrite { \
             raw: `line`[0], \
             d: date(`line`[0]), \
             built: date({year: toInteger(`line`[1]), month: 1, day: 1}), \
             epoch: datetime.fromepochmillis(toInteger(`line`[2])) \
         })",
        &file(&quoted_csv),
    )
    .unwrap();
    let quoted_row = db
        .query("MATCH (q:QuotedWrite) RETURN q.raw AS raw, q.d AS d, q.built AS built, q.epoch AS epoch")
        .unwrap();
    assert_eq!(quoted_row.rows[0]["raw"], string("2026-10-30"));
    assert_eq!(
        quoted_row.rows[0]["d"],
        Value::Date(temporal::parse_date("2026-10-30").unwrap())
    );
    assert_eq!(
        quoted_row.rows[0]["built"],
        Value::Date(temporal::parse_date("2025-01-01").unwrap())
    );
    assert_eq!(
        quoted_row.rows[0]["epoch"],
        Value::DateTime(temporal::parse_datetime("2026-10-30T12:00:00Z").unwrap())
    );

    db.query_with_params(
        "LOAD CSV FROM $f AS `line` \
         MERGE (q:QuotedMerge {id: `line`[0]}) \
         ON CREATE SET q.raw = `line`[1], q.built = date({year: toInteger(`line`[1]), month: 1, day: 1})",
        &file(&quoted_csv),
    )
    .unwrap();
    let quoted_merge = db
        .query("MATCH (q:QuotedMerge) RETURN q.raw AS raw, q.built AS built")
        .unwrap();
    assert_eq!(quoted_merge.rows[0]["raw"], string("2025"));
    assert_eq!(
        quoted_merge.rows[0]["built"],
        Value::Date(temporal::parse_date("2025-01-01").unwrap())
    );

    // 7. Planning under T1 and staging under T2 observes T2 for ALL clock-reading
    //    temporal values (both 0-arg/static-map and row-dependent).
    let t1 = temporal::parse_datetime("2026-01-01T00:00:00Z").unwrap();
    let t2 = temporal::parse_datetime("2026-10-30T12:34:56Z").unwrap();
    let planned = temporal::with_statement_clock(t1, || {
        let statement = hawdb_cypher::parse(
            "LOAD CSV WITH HEADERS FROM $f AS row \
             CREATE (:SplitClock { \
                 now: datetime(), \
                 tz_fixed: datetime({timezone: '+02:00'}), \
                 empty_map: date({}), \
                 null_map: date({year: NULL}), \
                 now_text: toString(datetime()), \
                 tz_row: datetime({timezone: row.tz}) \
             })",
        )
        .unwrap();
        crate::planner::plan_with_params(&statement, &BTreeMap::new()).unwrap()
    });
    let crate::planner::LogicalPlan::LoadCsvMutation { source, operation } = planned else {
        panic!("expected LoadCsvMutation");
    };
    let staged = temporal::with_statement_clock(t2, || {
        let mut rows = CsvRows::new(
            std::io::Cursor::new(b"tz\n+02:00\n".to_vec()),
            &source,
            hawdb_executor::load_csv::CsvImportLimits::default(),
        )
        .unwrap();
        let ledger = QueryMemoryLedger::for_query(&Default::default(), None).unwrap();
        materialize_load_csv_mutations(
            &mut rows,
            "row",
            &operation,
            MutationLimits::default(),
            &ledger,
            None,
        )
        .unwrap()
    });
    let (mutations, _) = staged.into_parts();
    let GraphMutation::CreateNode { properties, .. } = &mutations[0] else {
        panic!("{mutations:?}");
    };
    let expected_t2_plus2 = temporal::parse_datetime("2026-10-30T14:34:56+02:00").unwrap();
    let expected_t2_date = temporal::parse_date("2026-10-30").unwrap();
    assert_eq!(properties["now"], Value::DateTime(t2));
    assert_eq!(properties["tz_fixed"], Value::DateTime(expected_t2_plus2));
    assert_eq!(properties["tz_row"], Value::DateTime(expected_t2_plus2));
    assert_eq!(properties["empty_map"], Value::Date(expected_t2_date));
    assert_eq!(properties["null_map"], Value::Date(expected_t2_date));
    assert_eq!(properties["now_text"], string("2026-10-30T12:34:56Z"));

    // 8. Persistent WAL + checkpoint + reopen of LOAD CSV temporal writes.
    let db_path = dir.base.join("persistent-temporal-db");
    let pinned = temporal::parse_datetime("2026-10-30T12:00:00Z").unwrap();
    {
        let mut persistent = Database::open_with_config(&db_path, dir.config()).unwrap();
        temporal::with_statement_clock(pinned, || {
            persistent
                .query_with_params(
                    "LOAD CSV WITH HEADERS FROM $f AS row \
                     CREATE (:PersistedEvent { \
                         id: toInteger(row.id), \
                         day: date(row.day), \
                         at: datetime(row.ts), \
                         zoned: datetime({timezone: row.tz}), \
                         now: datetime() \
                     })",
                    &file(&bounds_csv),
                )
                .unwrap()
        });
        persistent.query("CHECKPOINT").unwrap();
    }
    let mut reopened = Database::open_with_config(&db_path, dir.config()).unwrap();
    let persisted = reopened
        .query(
            "MATCH (e:PersistedEvent) \
             RETURN e.id AS id, e.day AS day, e.at AS at, e.zoned AS zoned, e.now AS now \
             ORDER BY id",
        )
        .unwrap();
    assert_eq!(persisted.rows.len(), 2);
    assert_eq!(
        persisted.rows[0]["day"],
        Value::Date(temporal::parse_date("2026-10-30").unwrap())
    );
    assert_eq!(
        persisted.rows[0]["zoned"],
        Value::DateTime(temporal::parse_datetime("2026-10-30T14:00:00+02:00").unwrap())
    );
    assert_eq!(persisted.rows[0]["now"], Value::DateTime(pinned));

    // 9. ConcurrentDatabase autocommit UNWIND + LOAD CSV temporal writes under pinned clock.
    let concurrent = crate::ConcurrentDatabase::new(dir.database());
    temporal::with_statement_clock(pinned, || {
        concurrent
            .query_with_params(
                "UNWIND $rows AS row \
                 CREATE (:ConcurrentEvent { \
                     id: row.id, \
                     day: date(row.day), \
                     zoned: datetime({timezone: row.tz}), \
                     now: datetime() \
                 })",
                &BTreeMap::from([(
                    "rows".to_string(),
                    Value::List(vec![Value::Map(BTreeMap::from([
                        ("id".to_string(), Value::Int(1)),
                        ("day".to_string(), string("2026-10-30")),
                        ("tz".to_string(), string("+02:00")),
                    ]))]),
                )]),
            )
            .unwrap();
        concurrent
            .query_with_params(
                "LOAD CSV WITH HEADERS FROM $f AS row \
                 CREATE (:ConcurrentCsv {id: toInteger(row.id), day: date(row.day), now: datetime()})",
                &file(&bounds_csv),
            )
            .unwrap();
    });
    let conc_out = concurrent
        .query("MATCH (e:ConcurrentEvent) RETURN e.day AS day, e.zoned AS zoned, e.now AS now")
        .unwrap();
    assert_eq!(
        conc_out.rows[0]["day"],
        Value::Date(temporal::parse_date("2026-10-30").unwrap())
    );
    assert_eq!(
        conc_out.rows[0]["zoned"],
        Value::DateTime(temporal::parse_datetime("2026-10-30T14:00:00+02:00").unwrap())
    );
    assert_eq!(conc_out.rows[0]["now"], Value::DateTime(pinned));
    let conc_csv = concurrent
        .query("MATCH (e:ConcurrentCsv) RETURN e.id AS id, e.day AS day ORDER BY id")
        .unwrap();
    assert_eq!(
        column(&conc_csv, "day"),
        [
            Value::Date(temporal::parse_date("2026-10-30").unwrap()),
            Value::Date(temporal::parse_date("2026-10-31").unwrap()),
        ]
    );
}

#[cfg(feature = "test-support")]
#[test]
fn temporal_relationship_loads_resolve_endpoints_in_batch_without_guard_scans() {
    let dir = ImportDir::new("temporal-rel-batch");
    let mut db = dir.database();
    let mut nodes_csv = String::from("id,day\n");
    let mut edges_csv = String::from("a,b,ts\n");
    let mut unwind_rows = Vec::new();
    for day in 1..=25 {
        let current = format!("2026-10-{day:02}");
        let next = format!("2026-10-{:02}", (day % 25) + 1);
        nodes_csv.push_str(&format!("{day},{current}\n"));
        edges_csv.push_str(&format!("{current},{next},2026-10-{day:02}T12:00:00Z\n"));
        unwind_rows.push(Value::Map(BTreeMap::from([
            ("a".to_string(), string(&current)),
            ("b".to_string(), string(&next)),
            (
                "ts".to_string(),
                string(&format!("2026-10-{day:02}T12:00:00Z")),
            ),
        ])));
    }
    let nodes = dir.write("nodes.csv", &nodes_csv);
    let edges = dir.write("edges.csv", &edges_csv);
    db.query_with_params(
        "LOAD CSV WITH HEADERS FROM $f AS row \
         CREATE (:DayNode {id: toInteger(row.id), day: date(row.day)})",
        &file(&nodes),
    )
    .unwrap();

    let scans = hawdb_storage::store::matched_node_label_scans_for_test();
    db.query_with_params(
        "LOAD CSV WITH HEADERS FROM $f AS row \
         MATCH (a:DayNode {day: date(row.a)}), (b:DayNode {day: date(row.b)}) \
         CREATE (a)-[:CSV_NEXT {at: datetime(row.ts)}]->(b)",
        &file(&edges),
    )
    .unwrap();
    db.query_with_params(
        "UNWIND $rows AS row \
         MATCH (a:DayNode), (b:DayNode) \
         WHERE a.day = date(row.a) AND b.day = date(row.b) \
         MERGE (a)-[r:UNWIND_NEXT]->(b) \
         ON CREATE SET r.at = datetime(row.ts)",
        &BTreeMap::from([("rows".to_string(), Value::List(unwind_rows.clone()))]),
    )
    .unwrap();
    db.query_with_params(
        "UNWIND $rows AS row \
         MATCH (a:DayNode), (b:DayNode) \
         WHERE date(row.a) = a.day AND date(row.b) = b.day \
         MERGE (a)-[r:UNWIND_REV]->(b)",
        &BTreeMap::from([("rows".to_string(), Value::List(unwind_rows))]),
    )
    .unwrap();
    assert_eq!(
        hawdb_storage::store::matched_node_label_scans_for_test(),
        scans
    );
    assert_eq!(
        count(&mut db, "MATCH ()-[r:CSV_NEXT]->() RETURN count(r) AS c"),
        25
    );
    assert_eq!(
        count(&mut db, "MATCH ()-[r:UNWIND_NEXT]->() RETURN count(r) AS c"),
        25
    );
    assert_eq!(
        count(&mut db, "MATCH ()-[r:UNWIND_REV]->() RETURN count(r) AS c"),
        25
    );
}

use corro_types::delta::TxSession;
use corro_types::sub_compiler::{try_compile_single_table, TableLayout};
use criterion::{black_box, criterion_group, criterion_main, BatchSize, Criterion};
use rusqlite::{params, Connection};
use std::collections::HashMap;
use std::sync::Arc;

fn setup_main_db() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        CREATE TABLE services (
            id TEXT PRIMARY KEY,
            region TEXT NOT NULL,
            status TEXT NOT NULL,
            port INTEGER NOT NULL
        );
        CREATE TABLE nodes (
            region TEXT PRIMARY KEY,
            datacenter TEXT NOT NULL
        );
        INSERT INTO nodes (region, datacenter) VALUES ('eu', 'ams-1'), ('us', 'iad-1');
        ",
    )
    .unwrap();
    conn
}

fn bench_write_session_overhead(c: &mut Criterion) {
    let mut group = c.benchmark_group("write_tx_session_overhead");

    for batch_size in [100_i64, 1_000_i64] {
        group.bench_function(format!("without_session_{batch_size}_rows"), |b| {
            b.iter_batched(
                setup_main_db,

                |mut conn| {
                    let tx = conn.transaction().unwrap();
                    {
                        let mut stmt = tx
                            .prepare_cached(
                                "INSERT INTO services (id, region, status, port) VALUES (?1, 'eu', 'healthy', 8080)",
                            )
                            .unwrap();
                        for i in 0..batch_size {
                            stmt.execute(params![format!("svc-{i}")]).unwrap();
                        }
                    }
                    tx.commit().unwrap();
                },
                BatchSize::SmallInput,
            );
        });

        group.bench_function(format!("with_session_extract_{batch_size}_rows"), |b| {
            b.iter_batched(
                setup_main_db,

                |mut conn| {
                    let tx = conn.transaction().unwrap();
                    let mut session = TxSession::start(&tx, &["services"]).unwrap();
                    {
                        let mut stmt = tx
                            .prepare_cached(
                                "INSERT INTO services (id, region, status, port) VALUES (?1, 'eu', 'healthy', 8080)",
                            )
                            .unwrap();
                        for i in 0..batch_size {
                            stmt.execute(params![format!("svc-{i}")]).unwrap();
                        }
                    }
                    let delta = session.extract_delta(1).unwrap();
                    drop(session);
                    tx.commit().unwrap();
                    black_box(delta);
                },
                BatchSize::SmallInput,
            );
        });
    }

    group.finish();
}

fn bench_single_table_matching(c: &mut Criterion) {
    let mut group = c.benchmark_group("single_table_sub_matching_100_rows");

    let mut schemas = HashMap::new();
    schemas.insert(
        "services".to_string(),
        TableLayout {
            name: Arc::from("services"),
            columns: vec!["id".into(), "region".into(), "status".into(), "port".into()],
            pk_indices: vec![0],
        },
    );

    let sql = "SELECT id, port FROM services WHERE region = 'eu' AND status = 'healthy'";
    let plan = try_compile_single_table(sql, &schemas)
        .unwrap()
        .expect("single-table query must compile");

    // Pre-capture a 100-row TxDelta
    let sample_delta = {
        let mut conn = setup_main_db();
        let tx = conn.transaction().unwrap();
        let mut session = TxSession::start(&tx, &["services"]).unwrap();
        for i in 0..100 {
            let status = if i % 2 == 0 { "healthy" } else { "unhealthy" };
            tx.execute(
                "INSERT INTO services (id, region, status, port) VALUES (?1, 'eu', ?2, ?3)",
                params![format!("svc-{i}"), status, 8000 + i],
            )
            .unwrap();
        }
        let delta = session.extract_delta(1).unwrap();
        drop(session);
        tx.commit().unwrap();
        delta
    };

    group.bench_function("in_memory_session_matcher", |b| {
        b.iter_batched(
            || {
                try_compile_single_table(sql, &schemas)
                    .unwrap()
                    .unwrap()
                    .into_matcher(vec![])
            },
            |mut matcher| {
                let events = matcher.apply_tx_delta(black_box(&sample_delta));
                black_box(events);
            },
            BatchSize::SmallInput,
        );
    });

    // Baseline: legacy PK reconciliation querying main DB + materializing into sub DB
    group.bench_function("legacy_main_db_pk_reconcile", |b| {
        b.iter_batched(
            || {
                let main_conn = setup_main_db();
                let mut pks = Vec::with_capacity(100);
                for i in 0..100 {
                    let id = format!("svc-{i}");
                    let status = if i % 2 == 0 { "healthy" } else { "unhealthy" };
                    main_conn
                        .execute(
                            "INSERT INTO services (id, region, status, port) VALUES (?1, 'eu', ?2, ?3)",
                            params![&id, status, 8000 + i],
                        )
                        .unwrap();
                    pks.push(id);
                }
                let sub_conn = Connection::open_in_memory().unwrap();
                sub_conn
                    .execute_batch(
                        "CREATE TABLE query (id TEXT PRIMARY KEY, port INTEGER);",
                    )
                    .unwrap();
                (main_conn, sub_conn, pks)
            },

            |(main_conn, sub_conn, pks)| {
                let mut select_stmt = main_conn
                    .prepare_cached(
                        "SELECT id, port FROM services WHERE id = ?1 AND region = 'eu' AND status = 'healthy'",
                    )
                    .unwrap();
                let mut upsert_stmt = sub_conn
                    .prepare_cached("INSERT OR REPLACE INTO query (id, port) VALUES (?1, ?2)")
                    .unwrap();
                let mut del_stmt = sub_conn
                    .prepare_cached("DELETE FROM query WHERE id = ?1")
                    .unwrap();

                let mut matched = 0usize;
                for pk in &pks {
                    let mut rows = select_stmt.query(params![pk]).unwrap();
                    if let Some(row) = rows.next().unwrap() {
                        let id: String = row.get(0).unwrap();
                        let port: i64 = row.get(1).unwrap();
                        upsert_stmt.execute(params![id, port]).unwrap();
                        matched += 1;
                    } else {
                        del_stmt.execute(params![pk]).unwrap();
                    }
                }
                black_box(matched);
            },
            BatchSize::SmallInput,
        );
    });

    let _ = plan;
    group.finish();
}

fn bench_join_materialized_matching(c: &mut Criterion) {
    use corro_types::schema::parse_sql;
    use corro_types::sub_materialized::{
        apply_delta_to_materialized_tables, init_materialized_tables, MaterializedTableSpec,
    };

    let mut group = c.benchmark_group("join_sub_matching_100_rows");

    let schema = parse_sql(
        "
        CREATE TABLE services (
            id TEXT PRIMARY KEY,
            region TEXT NOT NULL,
            status TEXT NOT NULL,
            port INTEGER NOT NULL
        );
        CREATE TABLE nodes (
            region TEXT PRIMARY KEY,
            datacenter TEXT NOT NULL
        );
        ",
    )
    .unwrap();
    let layouts = schema.to_table_layouts();

    let mut specs = HashMap::new();
    for tbl_name in ["services", "nodes"] {
        let tbl = schema.tables.get(tbl_name).unwrap();
        let layout = layouts.get(tbl_name).unwrap();
        specs.insert(
            tbl_name.to_string(),
            MaterializedTableSpec::from_table(tbl, layout, None, true),
        );
    }

    let sample_delta = {
        let mut conn = setup_main_db();
        let tx = conn.transaction().unwrap();
        let mut session = TxSession::start(&tx, &["services", "nodes"]).unwrap();
        for i in 0..100 {
            let status = if i % 2 == 0 { "healthy" } else { "unhealthy" };
            tx.execute(
                "INSERT INTO services (id, region, status, port) VALUES (?1, 'eu', ?2, ?3)",
                params![format!("svc-{i}"), status, 8000 + i],
            )
            .unwrap();
        }
        let delta = session.extract_delta(1).unwrap();
        drop(session);
        tx.commit().unwrap();
        delta
    };

    group.bench_function("session_delta_materialized_join", |b| {
        b.iter_batched(
            || {
                let main_conn = setup_main_db();
                let mut sub_conn = Connection::open_in_memory().unwrap();
                let spec_list: Vec<_> = specs.values().cloned().collect();
                init_materialized_tables(&mut sub_conn, &main_conn, &spec_list).unwrap();
                drop(main_conn);
                sub_conn
                    .execute_batch("CREATE TABLE query (id TEXT PRIMARY KEY, datacenter TEXT, port INTEGER);")
                    .unwrap();
                sub_conn
            },

            |mut sub_conn| {
                let tx = sub_conn.transaction().unwrap();
                let _ = apply_delta_to_materialized_tables(&tx, black_box(&sample_delta), &specs).unwrap();
                {
                    let mut select_stmt = tx
                        .prepare_cached(
                            "SELECT s.id, n.datacenter, s.port FROM _sub_mat_services s JOIN _sub_mat_nodes n ON s.region = n.region WHERE s.id IN (SELECT id FROM temp_services) AND s.status = 'healthy'",
                        )
                        .unwrap();
                    let mut upsert_stmt = tx
                        .prepare_cached("INSERT OR REPLACE INTO query (id, datacenter, port) VALUES (?1, ?2, ?3)")
                        .unwrap();
                    let mut rows = select_stmt.query([]).unwrap();
                    while let Some(row) = rows.next().unwrap() {
                        let id: String = row.get(0).unwrap();
                        let dc: String = row.get(1).unwrap();
                        let port: i64 = row.get(2).unwrap();
                        upsert_stmt.execute(params![id, dc, port]).unwrap();
                    }
                }
                tx.execute_batch("DELETE FROM temp_services;").unwrap();
                tx.commit().unwrap();
            },
            BatchSize::SmallInput,
        );
    });

    group.bench_function("legacy_main_db_join_reconcile", |b| {
        b.iter_batched(
            || {
                let main_conn = setup_main_db();
let mut pks = Vec::with_capacity(100);
for i in 0..100 {
let id = format!("svc-{i}");
let status = if i % 2 == 0 { "healthy" } else { "unhealthy" };
main_conn
.execute(
"INSERT INTO services (id, region, status, port) VALUES (?1, 'eu', ?2, ?3)",
params![&id, status, 8000 + i],
)
.unwrap();
pks.push(id);
}
let sub_conn = Connection::open_in_memory().unwrap();
sub_conn
.execute_batch("CREATE TABLE query (id TEXT PRIMARY KEY, datacenter TEXT, port INTEGER);")
.unwrap();
(main_conn, sub_conn, pks)
},
|(main_conn, sub_conn, pks)| {
let mut select_stmt = main_conn
.prepare_cached(
"SELECT s.id, n.datacenter, s.port FROM services s JOIN nodes n ON s.region = n.region WHERE s.id = ?1 AND s.status = 'healthy'",
)
.unwrap();
let mut upsert_stmt = sub_conn
.prepare_cached("INSERT OR REPLACE INTO query (id, datacenter, port) VALUES (?1, ?2, ?3)")
.unwrap();
let mut del_stmt = sub_conn
.prepare_cached("DELETE FROM query WHERE id = ?1")
.unwrap();
for pk in &pks {
let mut rows = select_stmt.query(params![pk]).unwrap();
if let Some(row) = rows.next().unwrap() {
let id: String = row.get(0).unwrap();
let dc: String = row.get(1).unwrap();
let port: i64 = row.get(2).unwrap();
upsert_stmt.execute(params![id, dc, port]).unwrap();
} else {
del_stmt.execute(params![pk]).unwrap();
}
}
},
BatchSize::SmallInput,
);
});
    group.finish();
}

criterion_group!(
    benches,
    bench_write_session_overhead,
    bench_single_table_matching,
    bench_join_materialized_matching
);
criterion_main!(benches);

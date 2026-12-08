#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use sqlmodel::prelude::*;
use sqlmodel_sqlite::SqliteConnection;

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "records")]
struct Record {
    #[sqlmodel(primary_key, column = "tenant_key")]
    tenant: i64,
    #[sqlmodel(primary_key, column = "record_key")]
    code: String,
    visible: i64,
}

#[test]
fn keyset_pages_resume_composite_keys_after_deletes_and_preserve_join_cardinality() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw(
            "CREATE TABLE records (
                 tenant_key INTEGER NOT NULL, record_key TEXT NOT NULL COLLATE NOCASE,
                 visible INTEGER NOT NULL, PRIMARY KEY (tenant_key, record_key)
             );
             CREATE TABLE tags (tenant INTEGER, code TEXT);
             INSERT INTO records VALUES (1,'a',1),(1,'B',2),(1,'c',1),(2147483648,'a',1),(3,'z',0);
             INSERT INTO tags VALUES (1,'a'),(1,'a'),(1,'B'),(2147483648,'a'),(2147483648,'a');",
        )
        .unwrap();
        // Cursors preserve the stored keys before decoding Record::tenant as i64.
        // Read both keys through the driver, including one outside the driver's compact i32 range.
        let stored_keys: Vec<Vec<_>> = conn
            .query_sync("SELECT tenant_key, record_key FROM records WHERE record_key='a' ORDER BY tenant_key", &[])
            .unwrap()
            .iter()
            .map(|row| row.values().cloned().collect())
            .collect();
        assert_eq!(stored_keys.len(), 2);
        let filtered = || select!(Record).filter(Expr::raw("visible = 1 OR visible = 2"));
        let page = filtered()
            .page_by_primary_key(&cx, &conn, 2, None, OrderDirection::Asc)
            .await
            .expect("first page");
        let codes = |page: &KeysetPage<Record>| {
            page.items
                .iter()
                .map(|r| (r.tenant, r.code.clone()))
                .collect::<Vec<_>>()
        };
        assert_eq!(codes(&page), [(1, "B".into()), (1, "a".into())]);
        assert_eq!(page.next_key.as_ref(), Some(&stored_keys[0]));
        conn.execute_raw(
            "DELETE FROM records WHERE tenant_key=1 AND record_key='a';
                          INSERT INTO records VALUES (0,'early',1);",
        )
        .unwrap();
        let rest = filtered()
            .page_by_primary_key(&cx, &conn, 2, page.next_key.as_deref(), OrderDirection::Asc)
            .await
            .expect("resume from deleted identity");
        assert_eq!(codes(&rest), [(1, "c".into()), (2_147_483_648, "a".into())]);
        assert!(rest.next_key.is_none());

        let joined = || {
            select!(Record).join(Join::inner(
                "tags",
                Expr::table_column("records", "tenant_key")
                    .eq(Expr::table_column("tags", "tenant"))
                    .and(
                        Expr::table_column("records", "record_key")
                            .eq(Expr::table_column("tags", "code")),
                    ),
            ))
        };
        let tx = conn.begin(&cx).await.expect("begin");
        let reader = TransactionReader::new(&tx, Dialect::Sqlite);
        let first = joined()
            .page_by_primary_key(&cx, &reader, 1, None, OrderDirection::Desc)
            .await
            .expect("first joined root");
        assert_eq!(codes(&first), [(2_147_483_648, "a".into())]);
        assert_eq!(first.next_key.as_ref(), Some(&stored_keys[1]));
        let last = joined()
            .page_by_primary_key(
                &cx,
                &reader,
                1,
                first.next_key.as_deref(),
                OrderDirection::Desc,
            )
            .await
            .expect("second joined root");
        assert_eq!(codes(&last), [(1, "B".into())]);
        assert!(last.next_key.is_none());
        tx.rollback(&cx).await.expect("rollback");
        assert!(matches!(
            filtered()
                .page_by_primary_key(&cx, &conn, 0, None, OrderDirection::Asc)
                .await,
            Outcome::Err(_)
        ));
        assert!(matches!(
            filtered()
                .page_by_primary_key(&cx, &conn, 1, Some(&[Value::Null]), OrderDirection::Asc)
                .await,
            Outcome::Err(_)
        ));
        assert!(matches!(
            filtered()
                .page_by_primary_key(
                    &cx,
                    &conn,
                    1,
                    Some(&[Value::BigInt(1), Value::Default]),
                    OrderDirection::Asc
                )
                .await,
            Outcome::Err(_)
        ));
    });
}

#[test]
fn distinct_stored_spellings_and_incomplete_joined_identities() {
    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "lookup")]
    struct Lookup {
        #[sqlmodel(primary_key)]
        code: Option<String>,
        #[sqlmodel(primary_key)]
        part: i64,
    }
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw(
            "CREATE TABLE lookup(code TEXT COLLATE NOCASE, part INTEGER NOT NULL,
                            PRIMARY KEY(code COLLATE BINARY,part));
                          INSERT INTO lookup VALUES ('A',1),('a',1);
                          CREATE TABLE matches(code TEXT COLLATE BINARY);
                          INSERT INTO matches VALUES ('A'),('A');",
        )
        .unwrap();
        let first = select!(Lookup)
            .page_by_primary_key(&cx, &conn, 1, None, OrderDirection::Asc)
            .await
            .expect("upper-case key");
        assert_eq!(first.items[0].code.as_deref(), Some("A"));
        let second = select!(Lookup)
            .page_by_primary_key(
                &cx,
                &conn,
                1,
                first.next_key.as_deref(),
                OrderDirection::Asc,
            )
            .await
            .expect("lower-case key");
        assert_eq!(second.items[0].code.as_deref(), Some("a"));
        assert!(second.next_key.is_none());
        let joined = || {
            select!(Lookup).join(Join::inner(
                "matches",
                Expr::raw("matches.code IS lookup.code"),
            ))
        };
        let only = joined()
            .page_by_primary_key(&cx, &conn, 1, None, OrderDirection::Asc)
            .await
            .expect("exactly one qualifying spelling");
        assert_eq!(only.items[0].code.as_deref(), Some("A"));
        assert!(only.next_key.is_none());
        conn.execute_raw("INSERT INTO lookup VALUES (NULL,1); INSERT INTO matches VALUES(NULL);")
            .unwrap();
        assert!(matches!(
            joined()
                .page_by_primary_key(&cx, &conn, 1, None, OrderDirection::Desc)
                .await,
            Outcome::Err(_)
        ));
    });
}

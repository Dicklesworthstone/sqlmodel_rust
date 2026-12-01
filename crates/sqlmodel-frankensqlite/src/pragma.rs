//! Result labels for SQLite catalog queries. The worker returns positional rows.

/// Read a SQLite identifier, including a quoted schema containing punctuation.
fn identifier(input: &str) -> Option<(&str, &str)> {
    let input = input.trim_start();
    let first = *input.as_bytes().first()?;
    if matches!(first, b'"' | b'\'' | b'`' | b'[') {
        let end = if first == b'[' { b']' } else { first };
        let mut i = 1;
        while i < input.len() {
            if input.as_bytes()[i] == end {
                if first != b'[' && input.as_bytes().get(i + 1) == Some(&end) {
                    i += 2;
                    continue;
                }
                return Some((&input[1..i], &input[i + 1..]));
            }
            i += 1;
        }
        None
    } else {
        let len = input
            .find(|c: char| !(c.is_alphanumeric() || c == '_'))
            .unwrap_or(input.len());
        (len != 0).then(|| input.split_at(len))
    }
}

/// Quote each catalog identifier independently, including literal dots and quotes.
pub(super) fn column_pragma(table: &fsqlite_ast::QualifiedName) -> String {
    let quote = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let schema = table.schema.as_deref().map_or_else(String::new, |s| format!("{}.", quote(s)));
    format!("PRAGMA {schema}table_xinfo({})", quote(&table.name))
}

pub(super) fn infer_pragma_columns(upper_sql: &str) -> Vec<String> {
    let Some((mut name, mut rest)) = upper_sql.strip_prefix("PRAGMA").and_then(identifier) else {
        return Vec::new();
    };
    if let Some(qualified) = rest.trim_start().strip_prefix('.') {
        let Some(parts) = identifier(qualified) else {
            return Vec::new();
        };
        (name, rest) = parts;
    }
    let names: &[&str] = match name {
        "TABLE_INFO" => &["cid", "name", "type", "notnull", "dflt_value", "pk"],
        "TABLE_XINFO" => &[
            "cid",
            "name",
            "type",
            "notnull",
            "dflt_value",
            "pk",
            "hidden",
        ],
        "INDEX_LIST" => &["seq", "name", "unique", "origin", "partial"],
        "INDEX_INFO" => &["seqno", "cid", "name"],
        "INDEX_XINFO" => &["seqno", "cid", "name", "desc", "coll", "key"],
        "FOREIGN_KEY_LIST" => &[
            "id",
            "seq",
            "table",
            "from",
            "to",
            "on_update",
            "on_delete",
            "match",
        ],
        "FOREIGN_KEY_CHECK" => &["table", "rowid", "parent", "fkid"],
        "DATABASE_LIST" => &["seq", "name", "file"],
        "TABLE_LIST" => &["schema", "name", "type", "ncol", "wr", "strict"],
        "COLLATION_LIST" => &["seq", "name"],
        "WAL_CHECKPOINT" => &["busy", "log", "checkpointed"],
        "COMPILE_OPTIONS" => &["compile_options"],
        "INTEGRITY_CHECK" => &["integrity_check"],
        "QUICK_CHECK" => &["quick_check"],
        _ if !rest.contains(['(', '=']) => return vec![name.to_ascii_lowercase()],
        _ => &[],
    };
    names.iter().map(|name| (*name).to_owned()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn qualified_catalog_labels_follow_sqlite_column_order() {
        assert_eq!(
            infer_pragma_columns(r#"PRAGMA "ATTACHED.DB ""A""" . TABLE_XINFO("A")"#),
            [
                "cid",
                "name",
                "type",
                "notnull",
                "dflt_value",
                "pk",
                "hidden"
            ]
        );
        assert_eq!(
            infer_pragma_columns("PRAGMA [MAIN].INDEX_XINFO('IDX')"),
            ["seqno", "cid", "name", "desc", "coll", "key"]
        );
        assert_eq!(infer_pragma_columns("PRAGMA MAIN.TABLE_INFO(T)").len(), 6);
        assert_eq!(infer_pragma_columns("PRAGMA INDEX_INFO(I)").len(), 3);
    }
}

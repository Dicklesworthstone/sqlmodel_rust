//! Result labels for the positional rows returned by FrankenSQLite's worker.

use fsqlite_ast::{
    Cte, Expr, FromClause, JoinConstraint, QualifiedName, ResultColumn, SelectCore, SelectStatement,
    Statement, TableOrSubquery,
};

use crate::pragma::infer_pragma_columns;

pub(super) fn result_columns(
    sql: &str,
    catalog: impl Fn(&QualifiedName) -> Option<Vec<String>>,
) -> Vec<String> {
    let Ok(statements) = fsqlite_parser::parse_statements_with_scratch(sql, &mut Default::default())
    else {
        return Vec::new();
    };
    let resolver = Resolver { sql, catalog };
    match statements.last() {
        Some(Statement::Select(select)) => resolver.select(select, &[], 0),
        Some(Statement::Insert(insert)) => resolver.returning(&insert.returning, &insert.table),
        Some(Statement::Update(update)) => resolver.returning(&update.returning, &update.table.name),
        Some(Statement::Delete(delete)) => resolver.returning(&delete.returning, &delete.table.name),
        Some(Statement::Pragma(pragma)) => {
            let mut name = format!("PRAGMA {}", pragma.name.name.to_ascii_uppercase());
            if pragma.value.is_some() {
                name.push_str("()");
            }
            Some(infer_pragma_columns(&name))
        }
        _ => None,
    }
    .unwrap_or_default()
}

struct Resolver<'a, F> {
    sql: &'a str,
    catalog: F,
}

impl<F: Fn(&QualifiedName) -> Option<Vec<String>>> Resolver<'_, F> {
    fn label(&self, expr: &Expr, alias: Option<&str>) -> Option<String> {
        if let Some(alias) = alias {
            return Some(alias.to_owned());
        }
        if let Expr::Column(reference, _) = expr {
            return Some(reference.column.to_string());
        }
        let span = expr.span();
        self.sql
            .get(span.start as usize..span.end as usize)
            .map(str::to_owned)
    }

    fn returning(&self, columns: &[ResultColumn], table: &QualifiedName) -> Option<Vec<String>> {
        let mut names = Vec::new();
        for column in columns {
            match column {
                ResultColumn::Expr { expr, alias } => {
                    names.push(self.label(expr, alias.as_deref())?);
                }
                ResultColumn::Star | ResultColumn::TableStar(_) => {
                    names.extend((self.catalog)(table)?);
                }
            }
        }
        Some(names)
    }

    fn select<'a>(
        &self,
        select: &'a SelectStatement,
        outer: &[&'a [Cte]],
        depth: usize,
    ) -> Option<Vec<String>> {
        // A recursive CTE has an anchor projection (the first compound arm).
        // Bound metadata recursion for cyclic references without such a projection.
        if depth > 64 {
            return None;
        }
        let mut ctes = outer.to_vec();
        if let Some(with) = &select.with {
            ctes.push(&with.ctes);
        }
        match &select.body.select {
            SelectCore::Values(values) => Some(
                (1..=values.rows().first()?.len())
                    .map(|i| format!("column{i}"))
                    .collect(),
            ),
            SelectCore::Select { columns, from, .. } => {
                let mut names = Vec::new();
                for column in columns {
                    match column {
                        ResultColumn::Expr { expr, alias } => {
                            names.push(self.label(expr, alias.as_deref())?);
                        }
                        ResultColumn::Star => names.extend(self.all(from.as_ref()?, &ctes, depth)?),
                        ResultColumn::TableStar(table) => {
                            names.extend(self.qualified(from.as_ref()?, table, &ctes, depth)?);
                        }
                    }
                }
                Some(names)
            }
        }
    }

    fn source<'a>(
        &self,
        source: &'a TableOrSubquery,
        ctes: &[&'a [Cte]],
        depth: usize,
    ) -> Option<Vec<String>> {
        match source {
            TableOrSubquery::Table { name, .. } => {
                if name.schema.is_none() {
                    for (index, scope) in ctes.iter().enumerate().rev() {
                        if let Some(cte) = scope
                            .iter()
                            .find(|cte| cte.name.eq_ignore_ascii_case(&name.name))
                        {
                            if !cte.columns.is_empty() {
                                return Some(cte.columns.clone());
                            }
                            // A CTE sees the names at its definition site.
                            return self
                                .select(&cte.query, &ctes[..=index], depth + 1)
                                .map(derived_names);
                        }
                    }
                }
                (self.catalog)(name)
            }
            TableOrSubquery::Subquery { query, .. } => {
                self.select(query, ctes, depth + 1).map(derived_names)
            }
            TableOrSubquery::ParenJoin(from) => self.all(from, ctes, depth + 1),
            TableOrSubquery::TableFunction { name, .. } => (self.catalog)(&QualifiedName {
                schema: None,
                name: name.clone(),
            }),
        }
    }

    fn all<'a>(
        &self,
        from: &'a FromClause,
        ctes: &[&'a [Cte]],
        depth: usize,
    ) -> Option<Vec<String>> {
        if depth > 64 {
            return None;
        }
        let mut names = self.source(&from.source, ctes, depth)?;
        for join in &from.joins {
            let mut right = self.source(&join.table, ctes, depth)?;
            if let Some(JoinConstraint::Using(shared)) = &join.constraint {
                right.retain(|name| !shared.iter().any(|col| col.eq_ignore_ascii_case(name)));
            } else if join.join_type.natural {
                right.retain(|name| !names.iter().any(|col| col.eq_ignore_ascii_case(name)));
            }
            names.extend(right);
        }
        Some(names)
    }

    fn qualified<'a>(
        &self,
        from: &'a FromClause,
        qualifier: &QualifiedName,
        ctes: &[&'a [Cte]],
        depth: usize,
    ) -> Option<Vec<String>> {
        if depth > 64 {
            return None;
        }
        for source in std::iter::once(&from.source).chain(from.joins.iter().map(|j| &j.table)) {
            let (name, schema) = match source {
                TableOrSubquery::Table { name, alias, .. } => {
                    (alias.as_deref().unwrap_or(&name.name), name.schema.as_deref())
                }
                TableOrSubquery::Subquery { alias: Some(alias), .. } => (alias.as_str(), None),
                TableOrSubquery::TableFunction { name, alias, .. } => {
                    (alias.as_deref().unwrap_or(name), None)
                }
                TableOrSubquery::ParenJoin(group) => {
                    if let Some(names) = self.qualified(group, qualifier, ctes, depth + 1) {
                        return Some(names);
                    }
                    continue;
                }
                TableOrSubquery::Subquery { alias: None, .. } => continue,
            };
            if qualifier.name.eq_ignore_ascii_case(name)
                && qualifier.schema.as_deref().is_none_or(|q| {
                    schema.is_some_and(|s| s.eq_ignore_ascii_case(q))
                })
            {
                return self.source(source, ctes, depth);
            }
        }
        None
    }
}

// SQLite gives duplicate names in a derived table a numeric suffix. Leave
// duplicates in a top-level SELECT alone: callers can still access them by index.
fn derived_names(mut names: Vec<String>) -> Vec<String> {
    let mut used = std::collections::HashSet::new();
    for name in &mut names {
        if !used.insert(name.to_ascii_lowercase()) {
            let base = name
                .rsplit_once(':')
                .filter(|(_, n)| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
                .map_or(name.as_str(), |(base, _)| base);
            for i in 1.. {
                let candidate = format!("{base}:{i}");
                if used.insert(candidate.to_ascii_lowercase()) {
                    *name = candidate;
                    break;
                }
            }
        }
    }
    names
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels(sql: &str) -> Vec<String> {
        result_columns(sql, |table| match table.name.as_str() {
            "a" => Some(vec!["id".to_owned(), "left_value".to_owned()]),
            "b" => Some(vec!["id".to_owned(), "right_value".to_owned()]),
            _ => None,
        })
    }

    #[test]
    fn qualified_stars_keep_shared_keys_and_unqualified_stars_coalesce_them() {
        assert_eq!(
            labels("SELECT 'before' tag, r.*, 'after' tail FROM a l NATURAL JOIN b r"),
            ["tag", "id", "right_value", "tail"]
        );
        assert_eq!(
            labels("SELECT * FROM a l NATURAL LEFT JOIN b r"),
            ["id", "left_value", "right_value"]
        );
        assert_eq!(
            labels("SELECT * FROM (SELECT * FROM a JOIN b ON a.id=b.id)"),
            ["id", "left_value", "id:1", "right_value"]
        );
    }

    #[test]
    fn aliases_survive_literals_comments_compounds_and_nested_cte_scopes() {
        assert_eq!(
            labels("/* FROM */ SELECT 'FROM , )' AS \"comma, and quote\"\"\", 5 five UNION ALL SELECT 3, 4"),
            ["comma, and quote\"", "five"]
        );
        assert_eq!(
            labels("WITH a(x) AS (VALUES (1)), b AS (SELECT * FROM a) SELECT * FROM (WITH a(y) AS (VALUES (2)) SELECT * FROM b)"),
            ["x"]
        );
        assert_eq!(
            labels("WITH RECURSIVE t(n) AS (VALUES (1) UNION ALL SELECT n+1 FROM t WHERE n<3) SELECT * FROM t"),
            ["n"]
        );
        assert_eq!(
            labels("WITH c AS (SELECT 1) UPDATE b SET id=2 RETURNING 'FROM,AS' tag, *, id+1 next"),
            ["tag", "id", "right_value", "next"]
        );
    }
}

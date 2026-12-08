//! SQLite omits constraint conflict actions from every schema PRAGMA. Bind
//! the catalog clauses to their owning constraints before rendering a rebuild.

use crate::introspect::{sqlite_constraint_name, sqlite_tokens};

#[derive(Debug, Clone, PartialEq, Eq)]
enum Target {
    NotNull(String),
    Primary(Vec<(String, Option<String>)>),
    Unique(Vec<(String, Option<String>)>),
}

#[derive(Debug)]
struct Slot {
    target: Target,
    end: usize,
    action: Option<&'static str>,
}

const ACTIONS: [&str; 5] = ["ABORT", "FAIL", "IGNORE", "REPLACE", "ROLLBACK"];

/// Conflict policies on keys and NOT NULL declarations in a SQLite catalog snapshot.
#[derive(Debug, Clone, Default)]
pub struct SqliteConflictPolicies {
    constraints: Vec<(Target, Option<&'static str>)>,
    unreadable: Option<&'static str>,
}

impl SqliteConflictPolicies {
    pub(crate) fn is_empty(&self) -> bool {
        self.constraints.is_empty() && self.unreadable.is_none()
    }
    pub(crate) fn capture(sql: &str) -> Self {
        Self::from_sql(sql).unwrap_or_else(|why| Self {
            unreadable: Some(why),
            ..Self::default()
        })
    }
    pub(crate) fn from_sql(sql: &str) -> Result<Self, &'static str> {
        if !sqlite_tokens(sql).any(|(_, word)| word.eq_ignore_ascii_case("CONFLICT")) {
            return Ok(Self::default());
        }
        let slots = slots(sql)?;
        if slots.iter().enumerate().any(|(i, s)| {
            slots[..i]
                .iter()
                .any(|prior| prior.target == s.target && prior.action != s.action)
        }) {
            return Err("indistinguishable constraints have different conflict actions");
        }
        let constraints = if slots.iter().any(|slot| slot.action.is_some()) {
            slots
                .into_iter()
                .map(|slot| (slot.target, slot.action))
                .collect()
        } else {
            Vec::new()
        };
        Ok(Self {
            constraints,
            unreadable: None,
        })
    }

    pub(crate) fn apply(&self, sql: &str) -> Result<String, &'static str> {
        if let Some(reason) = self.unreadable {
            return Err(reason);
        }
        if self.constraints.is_empty() {
            return Ok(sql.to_owned());
        }
        let slots = slots(sql)?;
        let mut edits = Vec::new();
        let mut key_order = Vec::new();
        for (target, action) in &self.constraints {
            let mut matches = slots
                .iter()
                .enumerate()
                .filter(|(_, s)| &s.target == target);
            let Some((index, slot)) = matches.next() else {
                if action.is_some() {
                    return Err(
                        "a constraint with an explicit ON CONFLICT policy was removed or replaced",
                    );
                }
                continue;
            };
            if matches.next().is_some() && action.is_some() {
                return Err("ambiguous ON CONFLICT constraint");
            }
            if let Some(action) = action {
                match slot.action {
                    Some(existing) if existing == *action => {}
                    None => edits.push((slot.end, *action)),
                    _ => return Err("replacement has a conflicting ON CONFLICT action"),
                }
            }
            if !matches!(target, Target::NotNull(_)) {
                // SQLite tests REPLACE keys after other keys. For other
                // actions relative order matters when a row violates both.
                let effective = action.unwrap_or("ABORT");
                if effective != "REPLACE"
                    && key_order
                        .iter()
                        .any(|&(earlier, policy)| earlier > index && policy != effective)
                {
                    return Err("replacement changes precedence between ON CONFLICT actions");
                }
                if effective != "REPLACE" {
                    key_order.push((index, effective));
                }
            }
        }
        edits.sort_unstable();
        edits.dedup();
        let mut sql = sql.to_owned();
        for (end, action) in edits.into_iter().rev() {
            sql.insert_str(end, &format!(" ON CONFLICT {action}"));
        }
        Ok(sql)
    }

    pub(crate) fn rename_column(&mut self, from: &str, to: &str) {
        let rename = |name: &mut String| {
            if name.eq_ignore_ascii_case(from) {
                *name = to.to_ascii_lowercase();
            }
        };
        for (target, _) in &mut self.constraints {
            match target {
                Target::NotNull(name) => rename(name),
                Target::Unique(terms) | Target::Primary(terms) => {
                    for (name, _) in terms {
                        rename(name);
                    }
                }
            }
        }
    }
}

type Token<'a> = (usize, &'a str);

fn slots(sql: &str) -> Result<Vec<Slot>, &'static str> {
    let tokens: Vec<_> = sqlite_tokens(sql)
        .skip_while(|&(_, t)| t != "(")
        .skip(1)
        .collect();
    let mut slots = Vec::new();
    let mut collations = std::collections::HashMap::new();
    let mut start = 0;
    let mut depth = 0usize;
    for (i, &(_, token)) in tokens.iter().enumerate() {
        match token {
            "(" => depth += 1,
            ")" if depth > 0 => depth -= 1,
            "," | ")" if depth == 0 => {
                declaration_slots(&tokens[start..i], &mut slots, &mut collations)?;
                if token == ")" {
                    break;
                }
                start = i + 1;
            }
            _ => {}
        }
    }
    for slot in &mut slots {
        if let Target::Primary(terms) | Target::Unique(terms) = &mut slot.target {
            for (name, collation) in terms {
                collation.get_or_insert_with(|| {
                    collations
                        .get(name)
                        .cloned()
                        .unwrap_or_else(|| "binary".to_owned())
                });
            }
        }
    }
    Ok(slots)
}

fn identifier(token: &str) -> String {
    sqlite_constraint_name(token).to_ascii_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn named_constraints_bind_only_to_their_own_columns_and_keys() {
        for action in ACTIONS {
            let old = format!(
                r#"CREATE TABLE t(
                "odd,key" TEXT COLLATE NOCASE CONSTRAINT "PRIMARY KEY" NOT NULL ON CONFLICT {action},
                b INT NULL ON CONFLICT IGNORE, note TEXT DEFAULT 'UNIQUE ON CONFLICT REPLACE',
                CONSTRAINT "check)" CHECK(b IS NOT NULL) ON CONFLICT FAIL,
                CONSTRAINT "key," PRIMARY KEY(b, "odd,key") ON /* clause */ CONFLICT ROLLBACK,
                CONSTRAINT "NOT NULL" UNIQUE("odd,key" COLLATE NOCASE, b) ON CONFLICT IGNORE)"#
            );
            let generated = r#"CREATE TABLE copy("odd,key" TEXT COLLATE NOCASE NOT NULL, b INT,
                note TEXT, PRIMARY KEY(b, "odd,key"), UNIQUE("odd,key", b), CHECK(b IS NOT NULL))"#;
            let policies = SqliteConflictPolicies::from_sql(&old).unwrap();
            let sql = policies.apply(generated).unwrap();
            assert!(sql.contains(&format!("NOT NULL ON CONFLICT {action},")));
            assert!(sql.contains(r#"PRIMARY KEY(b, "odd,key") ON CONFLICT ROLLBACK"#));
            assert!(sql.contains(r#"UNIQUE("odd,key", b) ON CONFLICT IGNORE"#));
            assert_eq!(sql.matches(" ON CONFLICT ").count(), 3);
            assert_eq!(policies.apply(&sql).unwrap(), sql);
            for changed in [
                generated.replace("COLLATE NOCASE", "COLLATE BINARY"),
                generated.replace(
                    r#"PRIMARY KEY(b, "odd,key")"#,
                    r#"PRIMARY KEY("odd,key", b)"#,
                ),
                generated.replace(r#"UNIQUE("odd,key", b)"#, r#"UNIQUE(b, "odd,key")"#),
                generated.replace("NOT NULL,", "NULL,"),
            ] {
                assert!(policies.apply(&changed).is_err(), "{changed}");
            }
        }
    }
}

fn declaration_slots(
    part: &[Token<'_>],
    slots: &mut Vec<Slot>,
    collations: &mut std::collections::HashMap<String, String>,
) -> Result<(), &'static str> {
    let is = |i, word: &str| {
        part.get(i)
            .is_some_and(|&(_, t): &Token<'_>| t.eq_ignore_ascii_case(word))
    };
    let start = if is(0, "CONSTRAINT") { 2 } else { 0 };
    let table_key = is(start, "PRIMARY") || is(start, "UNIQUE");
    let table_check = is(start, "CHECK");
    let mut i = if table_key { start } else { 1 };
    let mut depth = 0usize;
    while i < part.len() {
        if part[i].1 == "(" {
            depth += 1;
        }
        if part[i].1 == ")" {
            depth = depth.saturating_sub(1);
        }
        if depth == 0
            && is(i, "COLLATE")
            && !table_key
            && let Some(&(_, name)) = part.get(i + 1)
        {
            collations.insert(identifier(part[0].1), identifier(name));
        }
        let primary = is(i, "PRIMARY") && is(i + 1, "KEY");
        let unique = is(i, "UNIQUE");
        let not_null = is(i, "NOT") && is(i + 1, "NULL");
        if depth == 0 && (primary || unique || not_null) {
            let mut end = i + usize::from(primary || not_null);
            let target = if table_key && (primary || unique) {
                if !is(end + 1, "(") {
                    return Err("incomplete SQLite key declaration");
                }
                let mut terms = Vec::new();
                end += 2;
                loop {
                    let name = part.get(end).ok_or("missing indexed column")?.1;
                    end += 1;
                    let collation = if is(end, "COLLATE") {
                        end += 2;
                        Some(identifier(part.get(end - 1).ok_or("missing collation")?.1))
                    } else {
                        None
                    };
                    if is(end, "ASC") || is(end, "DESC") {
                        end += 1;
                    }
                    terms.push((identifier(name), collation));
                    if is(end, ")") {
                        break;
                    }
                    if !is(end, ",") {
                        return Err("unrecognized SQLite key term");
                    }
                    end += 1;
                }
                if primary {
                    Target::Primary(terms)
                } else {
                    Target::Unique(terms)
                }
            } else if primary {
                if is(end + 1, "ASC") || is(end + 1, "DESC") {
                    end += 1;
                }
                Target::Primary(vec![(identifier(part[0].1), None)])
            } else if unique {
                Target::Unique(vec![(identifier(part[0].1), None)])
            } else {
                Target::NotNull(identifier(part[0].1))
            };
            let offset = part[end].0 + part[end].1.len();
            i = end + 1;
            let action = if is(i, "ON") && is(i + 1, "CONFLICT") {
                let action = ACTIONS
                    .into_iter()
                    .find(|action| is(i + 2, action))
                    .ok_or("unknown SQLite conflict action")?;
                i += 3;
                Some(action)
            } else {
                None
            };
            slots.push(Slot {
                target,
                end: offset,
                action,
            });
            continue;
        }
        // SQLite accepts a table CHECK conflict-clause for historical
        // compatibility; CHECK always uses ABORT regardless of this clause.
        // Explicit NULL is also syntactically permitted with a conflict
        // clause. It installs no constraint and accepts every NULL.
        if depth == 0
            && is(i, "ON")
            && is(i + 1, "CONFLICT")
            && !table_check
            && !is(i.saturating_sub(1), "NULL")
        {
            return Err("unrecognized SQLite conflict clause");
        }
        i += 1;
    }
    Ok(())
}

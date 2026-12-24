//! Opaque ODBC query wrappers. Keep the vendor's original text and quote rules.
use crate::{
    errors::{ConnectorXError, Result},
    sql::CXQuery,
};

fn unsupported() -> ConnectorXError {
    ConnectorXError::SqlQueryNotSupported(
        "ODBC cannot safely wrap this query or partition identifier".into(),
    )
}

// Token offsets, not a reprinted AST. A quoted token must never become a keyword.
fn words(sql: &str) -> Result<Vec<(usize, &str)>> {
    let b = sql.as_bytes();
    let mut i = 0;
    let mut depth = 0usize;
    let mut tokens = Vec::new();
    while i < b.len() {
        let start = i;
        let c = b[i];
        i += 1;
        match c {
            c if c.is_ascii_whitespace() => continue,
            b'-' if b.get(i) == Some(&b'-') => {
                while i < b.len() && !matches!(b[i], b'\r' | b'\n') {
                    i += 1;
                }
                continue;
            }
            b'/' if b.get(i) == Some(&b'*') => {
                i += 1;
                let end = sql[i..].find("*/").ok_or_else(unsupported)?;
                if sql[i..i + end].contains("/*") || b.get(i) == Some(&b'!') {
                    return Err(unsupported());
                }
                i += end + 2;
                continue;
            }
            b'\'' | b'"' | b'[' | b'`' => {
                let close = if c == b'[' { b']' } else { c };
                loop {
                    let next = *b.get(i).ok_or_else(unsupported)?;
                    i += 1;
                    if next == b'\\' {
                        return Err(unsupported());
                    }
                    if next == close {
                        if b.get(i) != Some(&close) {
                            break;
                        }
                        i += 1;
                    }
                }
            }
            b'(' => {
                depth += 1;
                continue;
            }
            b')' => depth = depth.checked_sub(1).ok_or_else(unsupported)?,
            b';' | b'$' | b'\\' | 0 => return Err(unsupported()),
            c if c.is_ascii_alphanumeric() || c == b'_' => {
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                    i += 1;
                }
                // A SELECT can have a data-modifying CTE. Look at every
                // nesting level before repeating it for bounds or partitions.
                let word = &sql[start..i];
                if ["insert", "update", "delete", "merge", "into"]
                    .iter()
                    .any(|keyword| word.eq_ignore_ascii_case(keyword))
                {
                    return Err(unsupported());
                }
            }
            _ => {
                i = start
                    + sql[start..]
                        .chars()
                        .next()
                        .ok_or_else(unsupported)?
                        .len_utf8()
            }
        }
        if depth == 0 {
            tokens.push((start, &sql[start..i]));
        }
    }
    if depth != 0 || tokens.is_empty() {
        return Err(unsupported());
    }
    Ok(tokens)
}

fn identifier(col: &str) -> Result<()> {
    let mut chars = col.bytes();
    if !chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == b'_')
        || !chars.all(|c| c.is_ascii_alphanumeric() || c == b'_')
    {
        return Err(unsupported());
    }
    Ok(())
}

fn split(sql: &str) -> Result<(&str, &str)> {
    let sql = sql.trim();
    let sql = sql.strip_suffix(';').unwrap_or(sql).trim_end();
    let tokens = words(sql)?;
    let is = |i: usize, k: &str| {
        tokens
            .get(i)
            .is_some_and(|(_, w)| w.eq_ignore_ascii_case(k))
    };
    let first = if is(0, "with") {
        (1..tokens.len())
            .find(|&i| is(i, "select"))
            .ok_or_else(unsupported)?
    } else {
        0
    };
    if !is(first, "select") {
        return Err(unsupported());
    }
    for i in first..tokens.len() {
        if (is(i, "select")
            && i != first
            && !["all", "union", "distinct", "except", "intersect"]
                .iter()
                .any(|k| is(i - 1, k)))
            || is(i, "top")
            || is(i, "for")
            || is(i, "with")
            || is(i, "option")
            || (is(i, "at") && is(i + 1, "isolation"))
        {
            return Err(unsupported());
        }
    }
    let start = tokens[first].0;
    Ok(sql.split_at(start))
}

fn wrap(sql: &str, projection: &str, alias: &str, filter: &str) -> Result<String> {
    let (prefix, body) = split(sql)?;
    Ok(format!(
        "{prefix}SELECT {projection} FROM (\n{body}\n) AS {alias}{filter}"
    ))
}

pub(crate) fn count_query(query: &CXQuery) -> Result<CXQuery> {
    Ok(CXQuery::Wrapped(wrap(
        query.as_str(),
        "count(*)",
        "CXTMPTAB_COUNT",
        "",
    )?))
}

pub(crate) fn get_partition_range_query(sql: &str, col: &str) -> Result<String> {
    identifier(col)?;
    wrap(
        sql,
        &format!("min(CXTMPTAB_RANGE.{col}), max(CXTMPTAB_RANGE.{col})"),
        "CXTMPTAB_RANGE",
        "",
    )
}

pub(crate) fn single_col_partition_query(
    sql: &str,
    col: &str,
    lower: Option<i64>,
    upper: Option<i64>,
) -> Result<String> {
    identifier(col)?;
    let column = format!("CXTMPTAB_PART.{col}");
    let predicate = match (lower, upper) {
        (Some(l), Some(u)) => format!("{l} <= {column} AND {column} < {u}"),
        (Some(l), None) => format!("{l} <= {column}"),
        (None, Some(u)) => format!("{column} < {u}"),
        (None, None) => format!("{column} IS NOT NULL"),
    };
    wrap(sql, "*", "CXTMPTAB_PART", &format!(" WHERE {predicate}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_the_cte_hints_and_the_original_query_text() {
        let prefix = "/*+ hint */ WITH q AS (SELECT 'WITH UR' AS x FROM t) ";
        let body = "select 'top 5' as x, id from q -- tail";
        let sql = format!("{prefix}{body}");
        for result in [
            count_query(&CXQuery::naked(&sql)).unwrap().to_string(),
            get_partition_range_query(&sql, "id").unwrap(),
            single_col_partition_query(&sql, "id", Some(-2), Some(3)).unwrap(),
        ] {
            assert!(result.starts_with(prefix));
            assert!(result.contains(&format!("{body}\n)")));
        }
    }

    #[test]
    fn never_repeat_writes_in_a_cte_when_looking_up_bounds_or_partitions() {
        for sql in [
            "WITH d AS (DELETE FROM t RETURNING id) SELECT id FROM d",
            "with i as (insert into t values (1) returning id) select id from i",
            "with u as (UpDaTe t set n = 3 returning id) select id from u",
            "with d as (select id from final table (merge into t using u)) select id from d",
        ] {
            assert!(count_query(&CXQuery::naked(sql)).is_err());
            assert!(get_partition_range_query(sql, "id").is_err());
            assert!(single_col_partition_query(sql, "id", None, Some(10)).is_err());
        }
        let read =
            "with q as (select 'delete' as \"update\", id from t /* insert */) select id from q";
        assert!(get_partition_range_query(read, "id").is_ok());
    }

    #[test]
    fn rejects_unproven_rewrites() {
        for bad in [
            "select top 3 * from t",
            "select * from t; delete from t",
            "select '",
            "select (1",
            "select 1 /*",
            "select 1 for update",
            "select 1 select 2",
            "select * from t with ur",
        ] {
            assert!(count_query(&CXQuery::naked(bad)).is_err(), "{bad}");
        }
        assert!(single_col_partition_query("select 1", "id) or 1=1 --", Some(0), Some(1)).is_err());
    }

    #[test]
    fn open_edges_keep_exactly_one_predicate() {
        let q = "SELECT id FROM t";
        let first = single_col_partition_query(q, "id", None, Some(3)).unwrap();
        let last = single_col_partition_query(q, "id", Some(3), None).unwrap();
        assert!(first.ends_with(" WHERE CXTMPTAB_PART.id < 3"));
        assert!(last.ends_with(" WHERE 3 <= CXTMPTAB_PART.id"));
    }
}

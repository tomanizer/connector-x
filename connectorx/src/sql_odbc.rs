//! Opaque ODBC query wrappers. Keep the vendor's original text and quote rules.
use crate::{
    errors::{ConnectorXError, Result},
    sql::CXQuery,
};

/// SQL family used for generated ODBC queries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OdbcSqlDialect {
    /// Unknown driver. Reject vendor-specific outer clauses.
    Generic,
    /// IBM Db2.
    Db2,
    /// ASE via TDS.
    Sybase,
}
use OdbcSqlDialect::*;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn preserves_db2_cte_literals_and_suffixes() {
        let sql="/*+ hint */ with q as (select 'WITH UR' as x from t) select * from q FOR READ ONLY OPTIMIZE FOR 10 ROWS WITH UR;";
        for result in [
            count_query(&CXQuery::naked(sql), &Db2).unwrap().to_string(),
            get_partition_range_query(sql, "id", &Db2).unwrap(),
            single_col_partition_query(sql, "id", -2, 3, &Db2).unwrap(),
        ] {
            assert!(result.starts_with("/*+ hint */ with q as (select 'WITH UR' as x from t)"));
            assert!(result.ends_with("FOR READ ONLY OPTIMIZE FOR 10 ROWS WITH UR"));
            assert!(!result.contains("q FOR READ"));
        }
    }
    #[test]
    fn preserves_hints_and_rejects_unproven_rewrites() {
        for dialect in [Generic, Db2, Sybase] {
            let q = "select 'top 5' as x, id from t HOLDLOCK -- tail";
            assert!(get_partition_range_query(q, "id", &dialect)
                .unwrap()
                .contains(&format!("{q}\n)")));
            for bad in [
                "select top 3 * from t",
                "select * from t; delete from t",
                "select '",
                "select (1",
                "select 1 /*",
                "select 1 for update",
                "select 1 select 2",
            ] {
                assert!(
                    count_query(&CXQuery::naked(bad), &dialect).is_err(),
                    "{bad}"
                );
            }
            assert!(single_col_partition_query(q, "id) or 1=1 --", 0, 1, &dialect).is_err());
        }
        assert!(get_partition_range_query("select * from t with ur", "id", &Generic).is_err());
    }
}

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

fn split(sql: &str, dialect: OdbcSqlDialect) -> Result<(&str, &str, &str)> {
    let sql = sql.trim();
    let sql = sql.strip_suffix(';').unwrap_or(sql).trim_end();
    let tokens = words(sql)?;
    let is = |i: usize, k: &str| {
        tokens
            .get(i)
            .is_some_and(|(_, w)| w.eq_ignore_ascii_case(k))
    };
    let first = if is(0, "with") {
        if dialect == Sybase {
            return Err(unsupported());
        }
        (1..tokens.len())
            .find(|&i| is(i, "select"))
            .ok_or_else(unsupported)?
    } else {
        0
    };
    if !is(first, "select") {
        return Err(unsupported());
    }
    let mut end = tokens.len();
    while dialect == Db2 && end > first {
        let n = if end >= 2
            && is(end - 2, "with")
            && ["ur", "cs", "rr", "rs"].iter().any(|k| is(end - 1, k))
        {
            2
        } else if end >= 3
            && is(end - 3, "for")
            && (is(end - 2, "read") || is(end - 2, "fetch"))
            && is(end - 1, "only")
        {
            3
        } else if end >= 4
            && is(end - 4, "optimize")
            && is(end - 3, "for")
            && tokens[end - 2].1.bytes().all(|c| c.is_ascii_digit())
            && (is(end - 1, "rows") || is(end - 1, "row"))
        {
            4
        } else {
            break;
        };
        end -= n;
    }
    for i in first..end {
        if (is(i, "select")
            && i != first
            && !["all", "union", "distinct", "except", "intersect"]
                .iter()
                .any(|k| is(i - 1, k)))
            || is(i, "top")
            || is(i, "into")
            || is(i, "for")
            || is(i, "with")
            || is(i, "option")
            || (is(i, "at") && is(i + 1, "isolation"))
            || (dialect == Sybase && is(i, "order") && is(i + 1, "by"))
        {
            return Err(unsupported());
        }
    }
    let start = tokens[first].0;
    let stop = tokens.get(end).map_or(sql.len(), |t| t.0);
    Ok((&sql[..start], &sql[start..stop], &sql[stop..]))
}

pub(crate) fn can_union(sql: &str) -> bool {
    matches!(split(sql, Db2), Ok(("", _, "")))
}

fn wrap(
    sql: &str,
    d: &OdbcSqlDialect,
    projection: &str,
    alias: &str,
    filter: &str,
) -> Result<String> {
    let (prefix, body, suffix) = split(sql, *d)?;
    Ok(format!(
        "{prefix}SELECT {projection} FROM (\n{body}\n) AS {alias}{filter}\n{suffix}"
    ))
}

/// Count rows without rewriting the projection or inner ordering.
pub fn count_query(query: &CXQuery, d: &OdbcSqlDialect) -> Result<CXQuery> {
    Ok(CXQuery::Wrapped(wrap(
        query.as_str(),
        d,
        "count(*)",
        "CXTMPTAB_COUNT",
        "",
    )?))
}
/// Compute integer range over the original result.
pub fn get_partition_range_query(sql: &str, col: &str, d: &OdbcSqlDialect) -> Result<String> {
    identifier(col)?;
    wrap(
        sql,
        d,
        &format!("min(CXTMPTAB_RANGE.{col}), max(CXTMPTAB_RANGE.{col})"),
        "CXTMPTAB_RANGE",
        "",
    )
}
/// Restrict the outer result to a half-open integer range.
pub fn single_col_partition_query(
    sql: &str,
    col: &str,
    lower: i64,
    upper: i64,
    d: &OdbcSqlDialect,
) -> Result<String> {
    identifier(col)?;
    wrap(
        sql,
        d,
        "*",
        "CXTMPTAB_PART",
        &format!(" WHERE {lower} <= CXTMPTAB_PART.{col} AND CXTMPTAB_PART.{col} < {upper}"),
    )
}

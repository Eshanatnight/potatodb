//! Parser for `DataFusion` `EXPLAIN` plan output into a structured tree.

use crate::results::QueryResults;

/// One operator node inside a parsed query execution plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanNode {
    /// Operator name (e.g. `Projection`, `Filter`, `ParquetExec`).
    pub operator: String,
    /// Optional trailing arguments or predicate details.
    pub detail: String,
    /// Child operators beneath this node.
    pub children: Vec<Self>,
}

/// Returns `true` when `results` looks like an `EXPLAIN` plan output.
#[must_use]
pub fn is_explain_results(results: &QueryResults) -> bool {
    results.title.as_deref() == Some("EXPLAIN Plan")
        || (results.headers.len() == 2
            && results.headers[0] == "plan_type"
            && results.headers[1] == "plan")
}

/// Extracts named plan sections (`(plan_type, root_nodes)`) from an `EXPLAIN` result table.
#[must_use]
pub fn parse_explain_results(results: &QueryResults) -> Vec<(String, Vec<PlanNode>)> {
    let mut sections = Vec::new();
    for row in results.iter_rows() {
        let Some(plan_text) = row.get(1) else {
            continue;
        };
        let plan_type = row.first().cloned().unwrap_or_else(|| "plan".to_string());
        let nodes = parse_plan_text(plan_text);
        if !nodes.is_empty() {
            sections.push((plan_type, nodes));
        }
    }
    sections
}

/// Parses indented lines from a `DataFusion` plan string into a tree of [`PlanNode`]s.
#[must_use]
pub fn parse_plan_text(text: &str) -> Vec<PlanNode> {
    let mut stack: Vec<(usize, PlanNode)> = Vec::new();
    let mut roots = Vec::new();

    for raw_line in text.lines() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let indent = raw_line.len() - raw_line.trim_start().len();
        let (operator, detail) = split_operator_detail(trimmed);
        let node = PlanNode {
            operator,
            detail,
            children: Vec::new(),
        };

        while let Some((top_indent, _)) = stack.last() {
            if *top_indent >= indent {
                if let Some((_, completed)) = stack.pop() {
                    if let Some((_, parent)) = stack.last_mut() {
                        parent.children.push(completed);
                    } else {
                        roots.push(completed);
                    }
                }
            } else {
                break;
            }
        }
        stack.push((indent, node));
    }

    while let Some((_, completed)) = stack.pop() {
        if let Some((_, parent)) = stack.last_mut() {
            parent.children.push(completed);
        } else {
            roots.push(completed);
        }
    }

    roots
}

fn split_operator_detail(line: &str) -> (String, String) {
    line.split_once(':').map_or_else(
        || (line.to_string(), String::new()),
        |(op, rest)| (op.trim().to_string(), rest.trim().to_string()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_indented_datafusion_plan_into_tree() {
        let plan = "\
Projection: users.id, users.name
  Filter: users.id > Int64(5)
    TableScan: users projection=[id, name]
";
        let roots = parse_plan_text(plan);
        assert_eq!(roots.len(), 1);
        assert_eq!(roots[0].operator, "Projection");
        assert_eq!(roots[0].detail, "users.id, users.name");
        assert_eq!(roots[0].children.len(), 1);
        assert_eq!(roots[0].children[0].operator, "Filter");
        assert_eq!(roots[0].children[0].children[0].operator, "TableScan");
    }

    #[test]
    fn detects_and_parses_explain_results() {
        let results = QueryResults::from_table(
            vec!["plan_type".to_string(), "plan".to_string()],
            vec![vec![
                "logical_plan".to_string(),
                "Projection: id\n  TableScan: items".to_string(),
            ]],
        );
        assert!(is_explain_results(&results));
        let sections = parse_explain_results(&results);
        assert_eq!(sections.len(), 1);
        assert_eq!(sections[0].0, "logical_plan");
        assert_eq!(sections[0].1[0].operator, "Projection");
    }
}

# Module 4 Part A — Spark SQL Comparison

## Objective

Reimplement the Module 3 department workload report using
Spark SQL and verify its results against the DataFrame API.

## Implementation

- Registered tickets and departments as temporary views.
- Excluded soft-deleted tickets.
- Used a LEFT JOIN to preserve tickets with missing
  department references.
- Calculated total, open and unassigned open ticket counts
  using conditional aggregation.

## Result Validation

Both implementations produced identical department-level
results.

| Metric | Value |
|---|---:|
| Departments | 10 |
| Total tickets | 5000 |
| Open tickets | 719 |
| Unassigned open tickets | 719 |

## Execution Plan Comparison

Both implementations produced equivalent physical plans.

- FileScan reads the required CSV columns.
- Filter excludes soft-deleted tickets.
- BroadcastHashJoin joins tickets with departments.
- Exchange redistributes data for department-level aggregation.
- HashAggregate calculates the required metrics.

The DataFrame implementation explicitly broadcasts departments,
while Spark automatically selected a broadcast join for SQL.

The DataFrame implementation creates a needs_assignment
column, whereas SQL evaluates the condition inside CASE WHEN.

## Conclusion

Spark SQL and the DataFrame API use the same underlying
execution engine.

SQL is convenient for readable reporting queries, while
the DataFrame API is useful for reusable and dynamically
constructed transformations.
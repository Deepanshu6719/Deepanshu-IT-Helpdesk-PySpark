# Module 5 Part B — Helpdesk window analytics

The job ranks agents within departments, tracks daily ticket volume and checks the latest status of every ticket against its event history. In the seed 42 run, all 5,000 ticket statuses matched their latest events.

## Run the job

From the project root, activate the Python environment. If the cleaned datasets are missing, follow [Part A](data_cleaning_and_udfs.md) to generate and clean the inputs. Then run the analytics job.

```bash
python -m jobs.window_analytics
```

Add `--inspect` to display sample rankings, daily changes and ticket status history. Both modes regenerate and validate all four reports.

The job reads `clean_tickets`, `flagged_tickets` and `clean_users` from `data/processed/module5/`, along with `data/dirty/ticket_status_events.csv`. It combines 4,800 clean and 200 flagged tickets and checks that all 5,000 ticket IDs are unique and populated. All tickets in this run had `is_deleted = false`.

## Reports

Each run replaces four Snappy-compressed Parquet directories under `data/processed/module5/analytics/`. The job reads them back and compares row counts, column names, data types and row contents. Comparing both directions with `exceptAll()` also checks duplicate counts. All four reports passed.

| Directory | One row represents | Rows in this run |
|---|---|---:|
| `agent_rankings` | An agent and department with eligible completed tickets | 100 |
| `top_agents` | A selected agent in a department’s top three | 30 |
| `department_workload` | One department on one calendar date | 3,530 |
| `latest_ticket_status` | The latest recorded event for one ticket | 5,000 |

## Which agents have the most completed tickets?

The job counts tickets currently marked `resolved` (1,759) or `closed` (1,216) once each. It attributes the 2,975 completions to the current assignee in the ticket’s department. This measures assigned workload. Identifying who performed the resolution would require checking the actor on the resolution event.

The count includes 119 flagged tickets. A missing title, for example, still allows an eligible ticket to contribute to the assignee’s total.

A `groupBy` produces one total per department and agent. Each agent then needs a position relative to the other agents in the same department. A window keeps those agent rows while assigning positions within each department.

| Selection rule | Tie handling | Rows across 10 departments |
|---|---|---:|
| `row_number() <= 3` | Higher completion count first, then lower agent ID | 30 |
| `rank() <= 3` | Equal counts share a rank, with gaps afterward | 33 |
| `dense_rank() <= 3` | Select the three highest distinct completion counts | 36 |

In department 3, agents 3 and 83 both had 27 completions and shared third rank. The ID tie-breaker put agent 3 in the third slot. It makes the selection reproducible and carries no performance meaning. The other two ranking functions order by completion count alone to preserve ties. Each department had 10 eligible agents and returned exactly three distinct agents.

## How does daily demand change?

The job groups tickets by department and creation date in Asia/Kolkata. The 5,000 tickets occupied 2,660 department-date pairs. A shared calendar covers January 1 through December 18, 2024, inclusive. Ten departments over 353 days yield 3,530 rows.

The 870 department-days without matching tickets receive zero. This assumes complete source coverage within the observed reporting period. A missing data extract would require investigation before zero-filling. A department absent from the entire input would need to come from a department reference list.

Within each department, the job orders dates from earliest to latest.

- The cumulative total includes the first row through the current row.
- The rolling total includes the current row and up to six preceding rows. One row per consecutive date makes this a calendar-day calculation.
- The seven-day average is available only after seven days. The first six rows per department have a null average, giving 60 nulls and 3,470 complete averages.

### Hand check for department 1

| January 2024 | Daily tickets | Cumulative | Rolling total | Seven-day average |
|---|---:|---:|---:|---:|
| 1 | 0 | 0 | 0 | NULL |
| 2 | 2 | 2 | 2 | NULL |
| 3 | 2 | 4 | 4 | NULL |
| 4 | 0 | 4 | 4 | NULL |
| 5 | 0 | 4 | 4 | NULL |
| 6 | 1 | 5 | 5 | NULL |
| 7 | 3 | 8 | 8 | 1.14 |
| 8 | 1 | 9 | 9 | 1.29 |
| 9 | 1 | 10 | 8 | 1.14 |
| 10 | 0 | 10 | 6 | 0.86 |
| 11 | 2 | 12 | 8 | 1.14 |

On January 11, the department had received 12 tickets since January 1. January 5–11 contributed `0 + 1 + 3 + 1 + 1 + 0 + 2 = 8` tickets, giving `8 / 7 = 1.14` tickets per day after rounding. The row-based calculations agreed with date-based windows using `unix_date()` and `rangeBetween()` across all 3,530 rows.

### How does today compare with yesterday and the same weekday last week?

The workload report uses `lag()` within each department, ordered by date. With one row per calendar day, an offset of 1 reaches yesterday and an offset of 7 reaches the same weekday last week. The changes are signed differences in ticket counts.

| Column | Meaning |
|---|---|
| `previous_day_tickets` | Yesterday’s ticket count |
| `daily_change` | Today’s count minus yesterday’s count |
| `previous_week_tickets` | Ticket count exactly seven days earlier |
| `weekly_change` | Today’s count minus the count exactly seven days earlier |

For department 1, January 9 had one ticket, just like January 8. January 2 had two tickets. The daily change was therefore 0 and the same-weekday change was −1.

| January 2024 | Today | Yesterday | Daily change | Seven days earlier | Weekly change |
|---|---:|---:|---:|---:|---:|
| 7 | 3 | 1 | +2 | NULL | NULL |
| 8 | 1 | 3 | −2 | 0 | +1 |
| 9 | 1 | 1 | 0 | 2 | −1 |
| 10 | 0 | 1 | −1 | 2 | −2 |
| 11 | 2 | 0 | +2 | 0 | +2 |

January 7 has a complete seven-day average because it includes January 1–7. Its weekly change is still null because December 31 falls outside the reporting period. January 8 can use the zero assigned to January 1 on the completed calendar.

The job verifies each previous count against the exact date using `rangeBetween(-1, -1)` and `rangeBetween(-7, -7)` on the numeric day. The 3,530 rows produced 3,520 daily comparisons and 3,460 same-weekday comparisons. Each department has one missing daily comparison and seven missing same-weekday comparisons at the start of the period.

## Does each ticket agree with its event history?

The job partitions 17,222 events by ticket ID, sorts by descending change time and then descending event ID, and keeps row number 1. The larger event ID breaks timestamp ties deterministically. This run had no ties within a ticket.

Ticket 1 moved from open through under review and in progress to resolved. Event 4 supplied its latest status. Ticket 2 had only its creation event, so its latest status was open and its previous status was null.

A full outer join checks both sets of IDs and compares statuses ticket by ticket. Matching totals alone could hide two tickets with swapped statuses. All 5,000 IDs matched, with no missing histories, missing tickets or status disagreements. This check establishes agreement at the latest event and leaves earlier transitions available for separate analysis.

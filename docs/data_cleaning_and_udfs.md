# Module 5 Part A — Helpdesk data cleaning and Python UDFs

The cleaning job recovered 5,000 unique tickets from 5,050 input rows. Of those tickets, 4,800 passed all checks and 200 need review. The priority benchmark produced matching counts for every input and label pair. The built-in Spark expression took 80.87% less time than the Python UDF in this local run.

## Reproduce the experiment

Run these commands from the project root in the activated Python environment. The generators recreate the synthetic input files. The cleaning job overwrites its three output directories.

```bash
python -m generators.generate_data --tickets 5000 --seed 42
python -m generators.generate_dirty_data
python -m jobs.data_cleaning
python -m jobs.udf_benchmark
```

## How the cleaning job treats records

The raw data provides a baseline. The dirty data generator copies the CSV files and introduces known problems so the cleaning decisions can be checked against that baseline.

| Field or condition | Decision and reason |
|---|---|
| Identical ticket rows | Remove extra copies across all columns. Verify that each remaining ticket ID occurs once. A conflicting version of the same ID requires investigation. |
| User email | Trim spaces and lowercase before comparing. Keep the row with the lowest ID per normalized email. The generator gives copies higher IDs, so this retains the original users in this dataset. |
| Requester and assignee IDs | Check requester IDs and populated assignee IDs against retained users. Both checks found zero missing references. |
| Missing title | Flag the ticket. Its existence still counts toward workload. |
| Status and priority | Standardize case and spacing. This fixed 50 uppercase statuses and 50 padded priorities. |
| Invalid priority | Preserve the source value and flag it. The project accepts low, medium, high and urgent. The source value `critical` gives no reliable indication of the intended priority. |
| Missing or invalid category | Flag it. A department can have several categories, so the department alone cannot identify the category. |
| Missing or conflicting department | Recover a missing department from a valid category when possible. Record the recovery separately. Flag unresolved gaps or conflicting departments. |
| Creation and update times | Flag missing timestamps or updates earlier than creation. Exclude unreliable intervals from duration calculations. |
| Missing assignee | Preserve the null. It identifies an unassigned ticket. Deduplication reduced the count from 723 to 719. |
| Missing deletion time | Preserve the null for tickets that have never been deleted. All 5,000 unique tickets had a null deletion time in this run. |

## Output and reporting

The job writes Snappy-compressed Parquet under `data/processed/module5/` and reads each dataset back to check counts, column names and data types.

| Dataset | Rows | Purpose |
|---|---:|---|
| `clean_tickets` | 4,800 | Tickets that passed every quality check |
| `flagged_tickets` | 200 | Tickets retained with the reasons they need review |
| `clean_users` | 1,000 | Users retained from 1,010 input rows |

The generator used separate groups of 50 tickets for missing titles, invalid priorities, invalid categories and reversed timestamps. A ticket with several issues would still be counted once in the flagged dataset.

For total ticket volume, include both ticket outputs. For a priority dashboard, group the 4,950 tickets with valid priorities by priority and show the other 50 as unknown. A missing title alone does not affect the priority count.

**Final integrity check.** Counts alone can hide a missing ID if another ID appears twice. Combine the two stored ticket ID columns with `unionByName`. Compare the combined IDs with the unique input IDs using `exceptAll` in both directions. Both differences must be empty. This check preserves duplicate counts.

## Priority classification benchmark

The benchmark generates 1,200,000 rows across eight partitions in local Spark with four worker threads. Each of six inputs appears 200,000 times.

| Input | Label | Rows |
|---|---|---:|
| urgent | Critical | 200,000 |
| high | Important | 200,000 |
| medium | Normal | 200,000 |
| low | Minor | 200,000 |
| NULL | Unknown | 200,000 |
| invalid | Unknown | 200,000 |

Only `urgent` maps to the display label `Critical`. An unrecognized source priority such as `critical` falls through to `Unknown`.

The job warms up both implementations by comparing their grouped results. It then alternates run order and times the same operation four times per implementation. Grouping by both priority and label forces Spark to compute the classification. A row count alone could skip that work.

| Run | Built-in when/otherwise (s) | Python UDF (s) |
|---|---:|---:|
| 1 | 0.2496 | 1.0791 |
| 2 | 0.1911 | 1.0086 |
| 3 | 0.1798 | 0.8412 |
| 4 | 0.1391 | 0.9298 |
| **Median** | **0.1855** | **0.9692** |

The Python UDF took **5.23 times as long** at the median. The timings include classification, grouping, sorting and collecting the small summary. They apply to this workload and machine.

Use the built-in expression for this mapping. Spark can evaluate it directly and avoid sending values to a Python worker. The Python UDF remains useful as a comparison for custom logic.

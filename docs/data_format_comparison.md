# Module 4 Part B — Helpdesk ticket storage and partitioning

For 5,000 tickets, Snappy-compressed Parquet used **59.50% less space than CSV**. The timing advantage varied across runs. The unpartitioned file is a reasonable default at this scale. The second Parquet layout demonstrates how Spark can skip directories for a status-specific dashboard.

## Reproduce the comparison

Run from the repository root with the project environment active. These commands regenerate the synthetic files and replace the two generated Parquet outputs.

```bash
python -m generators.generate_data --tickets 5000 --seed 42
python -m jobs.data_format_comparison
du -sh data/processed/tickets_by_status/status=*
```

The generator writes the same ticket dictionaries to CSV and JSON Lines. Spark applies the same 14-column schema to both inputs. The comparison checks row counts, column names and types, and row differences in both directions using `exceptAll()` to preserve duplicate counts. Those checks passed. The job writes the validated CSV DataFrame to Parquet and reads back 5,000 rows.

## Storage comparison

| Format | Data bytes | KiB |
|---|---:|---:|
| CSV | 1,096,385 | 1,070.69 |
| JSON Lines | 2,224,109 | 2,171.98 |
| Parquet with Snappy | 444,027 | 433.62 |

The Parquet measurement sums the unpartitioned output's data files and excludes checksums and the success marker. JSON Lines repeats field names in each record. The Parquet result reflects both columnar encoding and Snappy compression. CSV and JSON Lines were uncompressed.

## Counting tickets by status

```python
df.groupBy("status").count().collect()
```

This query needs only one of the 14 columns. With Parquet, Spark can read the status column and skip the other 13 through **column pruning**. CSV still requires scanning the text records to locate that field.

Each execution used a warm-up per format and four timed runs per format, alternating which went first. The timer included scanning, grouping and collecting the small result. DataFrame setup and file generation were outside the timer.

| Execution | CSV median (ms) | Parquet median (ms) |
|---|---:|---:|
| 1 | 120.5 | 91.2 |
| 2 | 97.0 | 98.3 |
| 3 | 108.5 | 99.2 |

In the latest execution, Parquet took 9.3 ms less than CSV, approximately 8.6% of the CSV time. CSV was slightly faster in the second execution. With 5,000 rows on a local machine, these timings do not establish a consistent speed advantage.

## Choosing a partition column

The target dashboard filters tickets by a single status. The dataset has five statuses, four priorities, ten departments, 50 categories, 991 requesters and 5,000 unique ticket IDs. Department counts are more even (478–522 per department), but a status filter would still need to consider every department directory. Partitioning by ticket ID would create 5,000 one-ticket directories.

Writing with `partitionBy("status")` produced these directories under `data/processed/tickets_by_status/`.

| Directory | Tickets | Disk usage from `du -sh` |
|---|---:|---:|
| `status=closed/` | 1,216 | 120K |
| `status=in_progress/` | 775 | 84K |
| `status=open/` | 719 | 80K |
| `status=resolved/` | 1,759 | 168K |
| `status=under_review/` | 531 | 64K |
| **Total** | **5,000** | **516K** |

The directory figures measure allocated disk space, including filesystem overhead. Use the data-byte measurements above for the format comparison.

The partitioned output retained the row count and all five status counts. Filtering for open tickets returned **719 rows**. The scan plan included `PartitionFilters: [isnotnull(status#540), (status#540 = open)]`. Spark can select the open directory and skip the other four. A count grouped across all statuses still needs every directory.

At this size, creating several small files can add overhead. The plan demonstrates **partition pruning**. The timing experiment compared CSV with unpartitioned Parquet and did not measure the speedup from partition pruning.

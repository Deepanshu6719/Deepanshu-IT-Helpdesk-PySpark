# IT Helpdesk & Ticketing Analytics — PySpark

A scalable data engineering and analytics project built using Apache Spark and PySpark for an existing FastAPI-based IT Helpdesk and Ticketing System.

## Project Objectives

- Process large-scale Helpdesk datasets.
- Perform data cleaning and transformation.
- Analyse ticket volume, resolution times and agent workload.
- Identify recurring technical issues and operational trends.
- Explore distributed computing and Spark performance optimization.
- Implement batch and streaming data pipelines.
- Integrate with the existing PostgreSQL-based Helpdesk application.

## Technology Stack

- Python 3.12
- Apache Spark 4.0.5
- PySpark 4.0.5
- OpenJDK 17
- Py4J
- Faker
- PostgreSQL (future integration)
- Delta Lake (future integration)

## Project Structure

```
Deepanshu-IT-Helpdesk-PySpark/
├── docs/
│   └── project_charter.md
├── experiments/
│   ├── dataframe_demo.py
│   ├── spark_setup.py
│   ├── memory_demo.py
│   └── parallel_demo.py
├── generators/
│   ├── generate_data.py
│   ├── generate_dirty_data.py
│   └── validate_data.py
├── jobs/
│   └── inspect_data.py
├── data/
│   ├── raw/
│   └── dirty/
├── .gitignore
├── requirements.txt
└── README.md
```

Generated datasets are excluded from version control and can be reproduced using the provided generators.

## Environment Setup

### Prerequisites

- Python 3.12
- Java 17
- Git

Verify the installed versions:

```bash
python3 --version
java -version
git --version
```

### Create and Activate a Virtual Environment

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### Install Dependencies

```bash
python -m pip install -r requirements.txt
```

### Configure Java

For Ubuntu with OpenJDK 17 installed at the standard location:

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
```

Adjust `JAVA_HOME` if Java is installed in a different location.

## Synthetic Data Generation

The project includes a reproducible synthetic data generator that creates eight related Helpdesk datasets.

Generate the default dataset:

```bash
python3 generators/generate_data.py
```

Generate a custom dataset:

```bash
python3 generators/generate_data.py --tickets 5000 --seed 42
```

Display available options:

```bash
python3 generators/generate_data.py --help
```

### Initial Dataset Statistics

The following counts correspond to the Module 1 baseline generated using 5,000 tickets and seed 42.

| Dataset | Records |
|---|---:|
| Departments | 10 |
| Roles | 2 |
| Users | 1,000 |
| User roles | 110 |
| Categories | 50 |
| Tickets | 5,000 |
| Ticket comments | 14,965 |
| Ticket status events | 17,222 |
| **Total** | **38,359** |

The generated datasets are stored in `data/raw/`.

## Data Validation

Validate the generated baseline datasets:

```bash
python3 generators/validate_data.py
```

The validation script checks:

- Primary key uniqueness
- Foreign-key relationships
- User-role relationships
- Ticket priorities and statuses
- Agent assignment rules
- Department consistency
- Comment authors
- Timestamp ordering
- Status transition history

The validator implements the configured synthetic dataset rules rather than every constraint of the existing operational backend.

## Dirty Data Generation

Generate datasets containing intentional data quality issues:

```bash
python3 generators/generate_dirty_data.py
```

The dirty datasets are stored separately in `data/dirty/`, preserving the clean baseline.

Introduced issues include:

- Missing ticket titles
- Inconsistent status capitalization
- Leading and trailing whitespace
- Invalid priority values
- Invalid category references
- Incorrect timestamp ordering
- Duplicate ticket records

The initial dirty ticket dataset contains 5,050 records, including 50 additional duplicate records.

Regenerate the dirty datasets whenever the baseline dataset changes.

## Running the PySpark Analytics Job

```bash
python3 jobs/inspect_data.py
```

The job performs:

- CSV ingestion
- Automatic schema inference
- Sample record inspection
- Total ticket counting
- Resolved ticket filtering
- Ticket aggregation by status
- Ticket aggregation by priority
- Urgent ticket filtering
- Ticket aggregation by department
- Unassigned ticket counting

## Initial Analytical Results

| Metric | Value |
|---|---:|
| Total tickets | 5,000 |
| Resolved tickets | 1,759 |
| Closed tickets | 1,216 |
| In-progress tickets | 775 |
| Open tickets | 719 |
| Under-review tickets | 531 |
| Urgent tickets | 251 |
| Unassigned tickets | 719 |

These results are derived from synthetic training data, not production records.

## Training Roadmap

| Module | Topic |
|---|---|
| 1 | Setup, Project Scoping & Spark Fundamentals |
| 2 | Resilient Distributed Datasets (RDDs) |
| 3 | DataFrames Core |
| 4 | Spark SQL & Data Sources |
| 5 | Cleaning, UDFs & Window Functions |
| 6 | Execution Internals & Performance Basics |
| 7 | Performance Tuning |
| 8 | Structured Streaming |
| 9 | Deployment & Integration |
| 10 | Checkpoint & Final Delivery |

## Current Status

### Module 1 — Setup, Project Scoping & Spark Fundamentals

Implementation completed:

- Environment and dependency setup
- Project charter
- Spark architecture and fundamentals
- Transformations and actions
- Lazy evaluation and execution plans
- Narrow and wide transformations
- Introductory Spark UI exploration
- Reproducible synthetic data generation
- Clean dataset validation
- Controlled dirty data generation
- Configurable ticket generation
- Initial PySpark analytics

Detailed Spark UI analysis is deferred to the execution internals module.

Module 1 implementation is ready for mentor review.

## Known Limitations

- Synthetic data generation currently holds records in memory.
- Department, user and category counts remain fixed.
- Ticket descriptions and comment templates have limited semantic realism.
- Status transition histories are synthetic and use simplified lifecycle assumptions.
- Automatic schema inference may not identify the intended type of entirely null columns.
- PostgreSQL integration and production-scale performance optimization will be implemented in later modules.

## Project Documentation

See [Project Charter](docs/project_charter.md) for project scope, business objectives, stakeholders, dataset requirements and open design questions.
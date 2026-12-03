# Project Charter — IT Helpdesk Analytics

## 1. Project Overview

The IT Helpdesk Analytics project is a scalable data-processing and analytics system built using Apache Spark and PySpark.

The project analyses historical IT support ticket data to identify operational trends, recurring technical issues, department workloads and agent performance.

It is designed as an independent analytics project that can eventually integrate with the existing FastAPI-based IT Helpdesk and Ticketing System.

## 2. Business Objectives

The project aims to answer the following business questions:

- Which departments generate the highest number of support tickets?
- Which ticket categories contain the most frequently reported issues?
- What is the average ticket resolution time?
- How are tickets distributed among support agents?
- Which priorities and statuses are most common?
- How does ticket volume change over time?
- At which stages of the ticket lifecycle do delays occur?

## 3. Stakeholders

- IT Helpdesk managers
- Department managers
- Technical support team leaders
- Support agents
- Business and data analysts

## 4. Input Datasets

| Dataset | Description | Initial estimated records |
|---|---|---:|
| Departments | Organizational departments | 10 |
| Users | Requesters and support agents | 1,000 |
| Categories | Department-specific ticket categories | 50 |
| Tickets | Historical support tickets | 5,000 |
| Ticket comments | Communication associated with tickets | 15,000 |
| Ticket status events | Historical ticket status transitions | 15,000 |

These are initial training dataset estimates. The generator will support configurable dataset sizes.

## 5. Data Quality Challenges

The synthetic datasets will intentionally contain controlled data quality issues, including:

- Missing values
- Duplicate records
- Inconsistent text capitalization
- Invalid categorical values
- Invalid foreign-key references
- Inconsistent timestamps
- Leading and trailing whitespace

Valid business conditions, such as unassigned tickets having null assigned-agent values, will not automatically be treated as data quality errors.

## 6. Technical Approach

- Generate reproducible synthetic datasets using Python and Faker.
- Store initial datasets in CSV format.
- Read and process datasets using PySpark.
- Perform data cleaning, filtering, aggregation and analytical computations.
- Gradually increase dataset sizes to study distributed processing and performance.
- Introduce Spark SQL, window functions, caching, partitioning and streaming throughout subsequent training modules.
- Integrate with the existing PostgreSQL Helpdesk database through JDBC in a later module.

## 7. Expected Deliverables

- Configurable synthetic data generator
- Reproducible raw datasets
- PySpark data-processing jobs
- Data cleaning and validation pipelines
- Business analytics reports
- Performance experiments
- Project documentation
- PostgreSQL integration

## 8. Project Scope

The project focuses on analytical processing rather than operational ticket management.

Authentication, authorization, ticket CRUD operations and other backend responsibilities remain part of the existing FastAPI application.

## 9. Open Question for Mentor

Should ticket status transition history be implemented as a permanent table in the existing Helpdesk backend, or should historical status events remain synthetic for the initial analytics implementation?

The current backend's ticket update timestamp alone is insufficient to reconstruct complete historical status transitions or reliable resolution durations.
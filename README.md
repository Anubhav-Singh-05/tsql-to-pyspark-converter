# T-SQL to PySpark Converter & Validation Framework

## Overview

The T-SQL to PySpark Converter & Validation Framework is a Databricks-based solution designed to automate the migration of T-SQL queries into equivalent PySpark DataFrame code.

Organizations migrating workloads from SQL Server to Apache Spark or Databricks often spend significant time manually rewriting SQL queries. This process is repetitive, error-prone, and requires extensive validation.

This project addresses that challenge by:

* Parsing T-SQL queries using SQLGlot
* Generating equivalent PySpark DataFrame code
* Supporting common SQL constructs and transformations
* Automatically validating generated output against the original SQL query
* Providing an interactive Databricks interface for query conversion and testing

---

## Problem Statement

During SQL Server to Databricks migration projects, developers must manually rewrite T-SQL queries into PySpark DataFrame transformations.

Challenges include:

* Manual conversion effort
* Human errors during migration
* Validation complexity
* Increased project timelines
* Inconsistent coding standards

This MVP automates the conversion process and provides a validation framework to ensure correctness of generated PySpark code.

---

## Solution Architecture

```text
T-SQL Query
      │
      ▼
SQLGlot Parser
      │
      ▼
Abstract Syntax Tree (AST)
      │
      ▼
Translation Engine
      │
      ├── Function Mapping
      ├── Clause Mapping
      ├── Join Translation
      ├── Aggregate Translation
      ├── CASE WHEN Translation
      └── Window Function Translation
      │
      ▼
PySpark Code Generator
      │
      ▼
Validation Harness
      │
      ├── Execute Original SQL
      ├── Execute Generated PySpark
      ├── Compare Row Counts
      ├── Compare Aggregations
      └── Verify Results
      │
      ▼
Validated PySpark Output
```

---

## Key Features

### SQL Conversion

Supported SQL components:

* SELECT
* WHERE
* GROUP BY
* HAVING
* ORDER BY
* LIMIT
* INNER JOIN
* LEFT JOIN
* Aggregate Functions
* CASE WHEN
* CTEs (Common Table Expressions)
* Window Functions

### Function Translation

Examples:

| T-SQL      | PySpark      |
| ---------- | ------------ |
| SUM()      | F.sum()      |
| COUNT()    | F.count()    |
| AVG()      | F.avg()      |
| YEAR()     | F.year()     |
| MONTH()    | F.month()    |
| DATEDIFF() | F.datediff() |
| UPPER()    | F.upper()    |
| LOWER()    | F.lower()    |

### Validation Framework

The framework automatically validates generated code by:

1. Executing the original T-SQL query.
2. Executing the generated PySpark code.
3. Comparing:

   * Row counts
   * Aggregate results
   * Numeric column summaries
4. Producing a validation report.

---

## Technology Stack

### Platform

* Databricks

### Programming Language

* Python

### Libraries

* SQLGlot
* PySpark

### Processing Engine

* Apache Spark

---

## Testing Coverage

The framework was tested using multiple query categories:

* Filtering Queries
* Join Queries
* Aggregation Queries
* HAVING Clauses
* Date Functions
* Window Functions
* CTE-Based Queries
* CASE WHEN Logic

Test scenarios include:

* Single table operations
* Multi-table joins
* Aggregations with grouping
* Ranking and analytical functions
* Customer segmentation use cases

---

## Validation Strategy

The validation harness ensures generated PySpark code produces results consistent with the original SQL query.

Validation checks:

* Row count comparison
* Aggregate metric comparison
* Numeric column validation
* Execution status tracking
* Error reporting

---

## Limitations

Current MVP limitations:

* Stored Procedures are not supported.
* Dynamic SQL is not supported.
* Recursive CTEs are not supported.
* MERGE statements are not supported.
* Vendor-specific T-SQL extensions may require additional mappings.

---

## Future Enhancements

Potential future improvements:

* Support for Stored Procedures
* MERGE Statement Conversion
* Recursive CTE Support
* Interactive Web UI
* Code Export Functionality
* AI-Assisted Query Optimization
* Support for Additional SQL Dialects

---

## Business Impact

Benefits of the solution:

* Reduced migration effort
* Faster SQL-to-PySpark conversion
* Improved migration accuracy
* Automated validation
* Reduced manual testing effort
* Increased developer productivity

---

## Author

Anubhav Singh

PG Diploma in Big Data Analytics (CDAC Sunbeam)


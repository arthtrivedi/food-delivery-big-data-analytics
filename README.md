# Food Delivery Big Data Analytics

## Project Overview
This repository hosts a university Big Data Systems project focused on building a distributed food-delivery analytics platform using MongoDB, Hadoop HDFS, and Apache Spark/PySpark.

## Problem Statement
Food-delivery platforms generate high-volume, high-velocity operational data (orders, delivery events, customer activity, and location context). Traditional single-node processing is not sufficient for scalable analytics, so this project plans a distributed architecture for storage and processing.

## Objectives
- Build a genuine distributed data pipeline for food-delivery analytics.
- Use MongoDB for NoSQL ingestion and flexible semi-structured storage.
- Use Hadoop HDFS for distributed storage across cluster nodes.
- Use Spark/PySpark for distributed preprocessing, processing, and analytics.
- Prepare the project for Spark DataFrame/RDD workflows and MLlib-based modeling.

## Technology Stack
- MongoDB Community Edition
- Hadoop HDFS
- Apache Spark / PySpark
- Spark DataFrames and RDDs
- Spark MLlib
- Python

## Planned Architecture
Planned layers:
1. **Ingestion Layer**: Source data intake and NoSQL staging in MongoDB.
2. **Distributed Storage Layer**: Raw/intermediate datasets persisted in HDFS.
3. **Distributed Processing Layer**: Spark jobs for cleaning, transformations, and aggregations.
4. **Analytics Layer**: Spark analytics and MLlib workflows (after schema validation).
5. **Reporting Layer**: Documented outputs, screenshots, and final academic presentation artifacts.

## MongoDB Role
MongoDB is planned as the NoSQL data layer for ingesting and storing flexible food-delivery records before distributed processing.

## HDFS Role
HDFS is planned as the distributed file system for storing large datasets and intermediate processing outputs across cluster nodes.

## Spark Role
Spark/PySpark is planned for distributed preprocessing, transformation, large-scale computation, and analytics/ML tasks.

## Planned Analytics
Planned analytics include delivery performance insights, customer behavior features, and clustering/segmentation workflows. Analytics implementation will begin only after the real dataset schema is verified.

## 3-Node Cluster Requirement
This project is planned to demonstrate a minimum 3-node setup:
- 1 Master node
- 2 Worker nodes

The final project demonstration must include node configuration, cluster status evidence, HDFS data distribution, distributed Spark execution, and final results.

## Data Pipeline (Planned)
1. Acquire/prepare approved dataset metadata and schema.
2. Ingest data into MongoDB staging collections.
3. Move data to HDFS distributed storage.
4. Run distributed Spark preprocessing and transformations.
5. Execute analytics/ML steps on the cluster.
6. Export documented outputs for evaluation.

## Team Responsibilities
Detailed ownership is in [`docs/contribution-plan.md`](docs/contribution-plan.md). Summary:
- Student 1: MongoDB/NoSQL, ingestion, HDFS, cluster configuration.
- Student 2: Spark/PySpark, distributed processing, analytics, feature engineering, K-Means segmentation.
- Both: Integration, testing, documentation, final presentation.

## Development Approach
- Incremental branch-based development using pull requests.
- Clear commit history to show individual contributions.
- Minimum five meaningful commits per student across the project timeline.
- Documentation-first setup, then phased implementation of ingestion, storage, processing, and analytics.

> **Current status:** This repository currently contains only the initial academic project skeleton and planning documentation. Cluster setup, analytics implementation, and benchmark/results generation are intentionally pending.

# Spark Functional Dependency Constraints — Reproducible Benchmark (derived from TPC-DS) and Paper

Reproducible benchmark suite and technical paper for functional-dependency (FD) shuffle elimination in Apache Spark SQL:

- **Spark PR:** [apache/spark#61680](https://github.com/apache/spark/pull/61680)
- **SPIP:** [SPARK-62827](https://issues.apache.org/jira/browse/SPARK-62827)
- **Pinned Spark commit:** [`32b2060431`](https://github.com/ammarchalifah/spark/commit/32b20604314558ecb8a4d335e7c4fdd4656738d6)
- **Paper:** [`paper/paper.pdf`](paper/paper.pdf) (LaTeX source in [`paper/paper.tex`](paper/paper.tex))

This repository does not include Apache Spark source code or the TPC-DS toolkit; the scripts download pinned commits. The one exception is the small generator patch in `patches/`, which contains lines of TPC code.

The FD Shuffle Benchmark is derived from the TPC-DS Benchmark and as such is not comparable to published TPC-DS Benchmark results, as the FD Shuffle Benchmark results do not comply with the TPC-DS Benchmark Specification.

## Repository layout

- `scripts/build-spark.sh` — clones `ammarchalifah/spark` at `32b2060431`, extracts the 103 TPC-DS queries from Spark's test resources, builds Apache Iceberg Spark runtime (`5a1f5a508e`), compiles the two thin FD catalogs (`catalogs/`), and uploads the bundle to S3.
- `scripts/generate-data-emr.sh` — launches a transient AWS EMR cluster that clones `databricks/tpcds-kit` (`1b7fb75`), optionally applies `patches/dsdgen-order-nulls.patch` for the order-consistent dataset, generates Parquet at `--scale-factor`, writes to S3, and keeps only the functional dependencies in `fds/valid_fds.csv` that hold in the generated data.
- `scripts/convert-iceberg-emr.sh` — launches a transient AWS EMR cluster to convert the Parquet dataset into Apache Iceberg tables partitioned by `bucket(<buckets>, <customer_key>)`.
- `scripts/run-benchmark-ec2.sh` — launches a standalone Spark EC2 cluster (1 driver + N workers) running the custom Spark PR build, executes TPC-DS and/or the 6 custom reporting queries (`queries/custom/`), stores CSVs, physical plans, and result hashes in S3 + `--output-dir`, and terminates the cluster on exit. The instances also terminate themselves after `--max-hours` (default 12).
- `scripts/teardown-ec2.sh` — terminates any leftover EC2 instances for a given `--run-id`.
- `paper/` — LaTeX source (`paper.tex`, figures, tables, SQL listings) and compiled `paper.pdf`.

## Dependency & version matrix

| Component | Version / Pin | Notes |
| --- | --- | --- |
| Apache Spark | Custom `5.0.0-SNAPSHOT` (Scala 2.13) from [PR #61680](https://github.com/apache/spark/pull/61680) (`32b2060431`) | Built with `-Phadoop-cloud` for S3A support. |
| Apache Iceberg | `iceberg-spark-runtime-4.2_2.13` from `apache/iceberg` (`5a1f5a508e`) | Iceberg has no `5.0` runtime module yet; the `4.2` (Scala 2.13) runtime is binary-compatible with Spark `5.0.0-SNAPSHOT` for the catalog/read/SPJ paths used here. `FdIcebergCatalog` wraps `SparkCatalog` and attaches FD constraints via Spark's DataSource V2 `Table.constraints()` API. |
| JDK | Java 21 (`javac`, `jar`, `java`) | Required by Spark 5.0's Maven enforcer (`[21,)`) for `build-spark.sh` and installed on EC2 (`openjdk-21-jdk-headless`). |
| TPC-DS toolkit | `databricks/tpcds-kit` (`1b7fb75`) | Cloned and compiled on EMR with `YACC="bison -y"` (Amazon Linux 2023 `bison` does not provide a `yacc` binary); optionally patched with `patches/dsdgen-order-nulls.patch`. |
| AWS EMR | `emr-spark-8.1.0` (or `emr-7.9.0`) | Used for data generation, FD validation, and Iceberg conversion. Use `m6i.xlarge` or larger for master (`m6i.large` is not supported on EMR). |
| AWS EC2 | Ubuntu 24.04 + AWS CLI v2 | Standalone Spark cluster (`run-benchmark-ec2.sh`) with `--max-hours` self-termination fallback. |

## Prerequisites

- AWS CLI v2 configured with a named profile. **Every script requires `--profile <name>` with no default.**
- An S3 bucket you own, a VPC subnet, an EC2 security group allowing intra-group traffic, an EC2 IAM instance profile with S3 read/write on your bucket, and standard EMR roles (`EMR_DefaultRole`, `EMR_EC2_DefaultRole`).
- For `build-spark.sh`: Java 21 (`javac`, `jar`), `git`, and enough disk/RAM to build Spark and Iceberg.

See `config.env.example` for all configurable parameters.

## Quickstart (small-scale SF1 example)

Verified end-to-end on AWS at SF1 (`order-nulls`). Chain commands with `&&` so a failure in an earlier step does not launch EC2.

```bash
# 1. Build custom Spark PR + Iceberg runtime + FD catalogs and upload to S3
./scripts/build-spark.sh \
  --profile my-aws-profile \
  --region eu-central-1 \
  --s3-bucket my-bench-bucket

# 2. Generate TPC-DS SF1 Parquet data on EMR (standard or order-nulls)
./scripts/generate-data-emr.sh \
  --profile my-aws-profile \
  --region eu-central-1 \
  --s3-bucket my-bench-bucket \
  --subnet-id subnet-xxxxxxxx \
  --scale-factor 1 \
  --dataset order-nulls \
  --core-count 2 \
  --wait

# 3. Convert Parquet to Iceberg (bucketed by customer key) on EMR
./scripts/convert-iceberg-emr.sh \
  --profile my-aws-profile \
  --region eu-central-1 \
  --s3-bucket my-bench-bucket \
  --subnet-id subnet-xxxxxxxx \
  --scale-factor 1 \
  --dataset order-nulls \
  --buckets 16 \
  --core-count 2 \
  --wait

# 4. Run benchmarks on an EC2 standalone Spark cluster with the custom Spark build
./scripts/run-benchmark-ec2.sh \
  --profile my-aws-profile \
  --region eu-central-1 \
  --s3-bucket my-bench-bucket \
  --subnet-id subnet-xxxxxxxx \
  --security-group-id sg-xxxxxxxx \
  --iam-instance-profile my-ec2-s3-profile \
  --scale-factor 1 \
  --dataset order-nulls \
  --format both \
  --suites both \
  --buckets 16 \
  --driver-type r6i.xlarge \
  --worker-type r6id.2xlarge \
  --worker-count 2 \
  --driver-mem 16g \
  --exec-mem 16g \
  --exec-cores 4 \
  --max-hours 2 \
  --output-dir ./results
```

`--buckets` must have the same value in steps 3 and 4. It is also the number of shuffle partitions; use 256 or more at large scale factors.

The runner collects every result row on the driver to hash it, so large scale factors need a large `--driver-mem`.

## TPC notice

The FD Shuffle Benchmark is derived from the TPC-DS Benchmark and as such is not comparable to published TPC-DS Benchmark results, as the FD Shuffle Benchmark results do not comply with the TPC-DS Benchmark Specification.

TPC Benchmark and TPC-DS are trademarks of the Transaction Processing Performance Council (TPC). This project is not affiliated with or endorsed by the TPC.

Deviations from the TPC-DS specification:

- Queries run one at a time, once per setting. There is no load test, throughput test, data maintenance or audit, and no TPC metric is reported.
- The queries come from Apache Spark's test resources, with fixed parameters and Spark SQL syntax.
- Functional dependencies are declared on the tables, and the Iceberg tables are bucketed by customer key.
- `--dataset order-nulls` uses a modified data generator.
- The queries in `queries/custom/` are not TPC-DS queries.

Licensing:

- The scripts download `databricks/tpcds-kit` and the queries when they run. By running them you accept the [TPC EULA](patches/TPC-EULA.txt).
- `patches/` modifies TPC source code and is distributed under the TPC EULA. The rest of the repository uses the Apache License 2.0.
- If you publish results, include the first paragraph of this section, and do not compare them with official TPC results.

## Paper

The compiled paper is at [`paper/paper.pdf`](paper/paper.pdf). To rebuild from source:

```bash
cd paper
tectonic paper.tex   # or pdflatex paper.tex (run twice)
```

## Acknowledgments

Thanks to Zamil Majdy for being a thoughtful discussion partner, challenging the ideas, and helping strengthen the proposal and direction of this initiative.

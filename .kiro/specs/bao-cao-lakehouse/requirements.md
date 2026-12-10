# Requirements Document

## Introduction

Xây dựng báo cáo kỹ thuật hệ thống Data Lakehouse bán lẻ theo kiến trúc Medallion (Oracle/CSV → Spark → Bronze/Silver/Gold trên Iceberg + MinIO → Trino → Superset). Báo cáo gồm ba chương: Chương 1 (bài toán và mục tiêu), Chương 2 (thiết kế kiến trúc), Chương 4 (data pipeline). Nội dung được suy luận hoàn toàn từ mã nguồn, cấu hình và tài liệu hiện có trong workspace.

## Glossary

- **Báo cáo**: Tài liệu kỹ thuật dạng Markdown, ghi lại thiết kế và triển khai hệ thống Data Lakehouse.
- **Report Generator**: Thành phần sinh nội dung báo cáo từ phân tích mã nguồn.
- **Workspace**: Thư mục gốc dự án `d:\Learning\Học\DE\slide TPBank\project-de`.
- **Source Analysis**: Quá trình đọc và phân tích mã nguồn, cấu hình YAML, DDL SQL và tài liệu Markdown hiện có.
- **CẦN XÁC MINH**: Nhãn đánh dấu nội dung chưa đủ căn cứ trong mã nguồn.
- **CẦN BỔ SUNG MINH CHỨNG**: Nhãn đánh dấu logic đã có nhưng thiếu số liệu hoặc ảnh vận hành.
- **Medallion Architecture**: Kiến trúc ba tầng Bronze → Silver → Gold cho dữ liệu.

## Requirements

### Requirement 1: Source-based Content Generation

**User Story:** As a Senior Data Engineer, I want the report content to be derived entirely from existing source code and documentation, so that the report accurately reflects what is actually implemented.

#### Acceptance Criteria

1. WHEN the report is generated, THE Report Generator SHALL analyze all files in `src/`, `infrastructure/airflow/dags/`, `src/sql/ddl/`, `src/config/`, and `docs/` before writing any content.
2. THE Report Generator SHALL mark claims without source code evidence with `[CẦN XÁC MINH]` or `[CẦN BỔ SUNG MINH CHỨNG]`.
3. THE Report Generator SHALL NOT fabricate performance numbers, row counts, or timing data not found in the codebase.
4. WHEN a feature is described in documentation but not found in code, THE Report Generator SHALL label it `[ĐỀ XUẤT]` rather than presenting it as implemented.

### Requirement 2: Chapter 1 — Problem Statement

**User Story:** As a Senior Data Engineer, I want Chapter 1 to explain the problem and objectives without describing technical solutions in detail, so that it stays within 3 pages.

#### Acceptance Criteria

1. THE Report Generator SHALL describe the retail business context, Oracle and CSV source systems, and their limitations in section 1.1.
2. WHEN describing data quality issues, THE Report Generator SHALL cite specific evidence from `bronze_tables.yaml` and DDL files rather than making general claims.
3. THE Report Generator SHALL list business requirements (YN-xx) in section 1.2 derived from Gold table configurations in `gold_tables.yaml` and serving code.
4. THE Report Generator SHALL explicitly state what is out of scope (dbt, Polaris, real-time CDC, full BI dashboard, PII masking, quarantine replay, HA production).

### Requirement 3: Chapter 2 — Architecture Design

**User Story:** As a Senior Data Engineer, I want Chapter 2 to cover architecture design across 7 pages without overlapping with pipeline details in Chapter 4, so that each chapter has distinct scope.

#### Acceptance Criteria

1. THE Report Generator SHALL list 19 Docker services (not 20) and their roles in section 2.2, citing `docker-compose.yml`.
2. WHEN describing technology choices in section 2.3, THE Report Generator SHALL include a rationale column linked to architectural requirements, not generic theory.
3. THE Report Generator SHALL describe the two catalog names (`lakehouse` for Spark, `iceberg` for Trino) pointing to the same Iceberg REST endpoint.
4. THE Report Generator SHALL place SCD2 algorithm details, watermark calculation details, and DQ rule specifics in Chapter 4, not Chapter 2.

### Requirement 4: Chapter 4 — Data Pipeline

**User Story:** As a Senior Data Engineer, I want Chapter 4 to cover the full data pipeline across 18 pages with concrete technical detail, so that readers understand the actual implementation.

#### Acceptance Criteria

1. THE Report Generator SHALL describe the watermark mechanism for all five pipeline segments (Oracle→Bronze, CSV→Bronze, Bronze→Silver, Silver→Gold fact, Silver→Gold dim) in section 4.1.
2. WHEN describing the Bronze layer, THE Report Generator SHALL explain the six steps of `load_table` as implemented in `bronze_ingestor.py`, including JDBC partitioning for large tables.
3. WHEN describing the Silver layer, THE Report Generator SHALL explain all eight steps of `BaseSilver.run` including the ordering constraint (Quarantine written last, after DQ check passes).
4. THE Report Generator SHALL explain that Silver uses a single Bronze table per entity (not separate Oracle/CSV tables), with `_source_system` distinguishing sources.
5. WHEN describing SCD2 for dimension tables, THE Report Generator SHALL explain late arrival handling and the mechanism for dropping unchanged versions.
6. THE Report Generator SHALL explain the price snapshot mechanism (BR-05) in `fact_sales`: price captured from Silver SCD2 history matching the order date, preserved on subsequent updates.
7. THE Report Generator SHALL describe the customer segmentation logic (BR-12) including the `vip_top_pct` parameter and per-source comparison.
8. THE Report Generator SHALL provide at least three SQL query examples on Gold tables in section 4.5.

### Requirement 5: Accuracy and Consistency Constraints

**User Story:** As a Senior Data Engineer, I want the report to avoid specific errors and inconsistencies, so that it can be used directly for academic review.

#### Acceptance Criteria

1. THE Report Generator SHALL NOT write that there are two separate Bronze tables for Oracle and CSV sources.
2. THE Report Generator SHALL NOT state that `customer_segment` is a column in `dim_customers`.
3. THE Report Generator SHALL NOT describe `load_mode` in YAML as a runtime switch between full and incremental load.
4. THE Report Generator SHALL NOT state that DQ-04 is applied to any table (it is defined in `dq_rules.yaml` but no table uses it).
5. THE Report Generator SHALL NOT describe automatic quarantine replay as implemented.
6. THE Report Generator SHALL NOT state that Gold dimension tables use SCD2 (they use SCD1 from Silver's current version).
7. IF describing service count, THE Report Generator SHALL state 19 services (not 20), and SHALL NOT mention nginx as a service in this project.

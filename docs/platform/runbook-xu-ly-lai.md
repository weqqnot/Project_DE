# Runbook xử lý lại, lùi dữ liệu và phản ứng cảnh báo

> Dùng khi dữ liệu trong lakehouse **sai** hoặc **thiếu** mà cần sửa lại. Các lệnh vận hành hằng ngày (xem RAM, log, chạy bù) nằm ở [lenh-van-hanh-giam-sat.md](../lenh-van-hanh-giam-sat.md); file này chỉ nói chuyện "có sự cố thì làm gì".

## 0. Tra nhanh: gặp tình huống nào thì làm mục nào

| Tình huống | Làm | Mất dữ liệu? |
|---|---|---|
| Task Silver/Gold **fail** giữa chừng | [Mục 2](#2-pipeline-lỗi-giữa-chừng-không-cần-lùi-gì) — chỉ cần sửa lỗi rồi chạy lại | Không |
| Nguồn **sửa lại** dữ liệu của vài ngày đã nạp | [Mục 3](#3-nguồn-sửa-dữ-liệu-của-một-khoảng-ngày-đã-nạp) — xử lý lại khoảng ngày | Không |
| Một lô đã nạp **SUCCESS** nhưng dữ liệu sai (nguồn gửi nhầm, bug code) | [Mục 4](#4-lùi-một-lô-đã-nạp-sai) — lùi lô đó | Không (các lô sau tự nạp lại) |
| Sửa logic của **1 bảng Silver**, cần tính lại toàn bộ bảng | [Mục 5](#5-dựng-lại-toàn-bộ-một-bảng-silver) — dựng lại bảng | Không |
| Có **dòng lỗi** trong quarantine cần sửa | [Mục 6](#6-xử-lý-dòng-lỗi-trong-quarantine) | Không |
| Nhận **email cảnh báo** từ Superset | [Mục 7](#7-nhận-email-cảnh-báo-thì-làm-gì) | — |

---

## 1. Ba điều phải hiểu trước khi lùi bất cứ thứ gì

**1) Mốc nạp lấy từ chính bảng đích, không có bảng trạng thái riêng.**
Bronze lấy mốc = `max(updated_at)` / `max(_file_date)` trong Bronze; Silver = `max(_ingested_at)` trong Silver **và quarantine**; Gold fact = `max(_silver_updated_at)` trong fact.
→ Xoá hoặc lùi dữ liệu ở một bảng = **mốc của bảng đó tự lùi theo** → lần chạy sau **tự xử lý lại** phần đã bị lùi. Không phải sửa mốc bằng tay.

**2) Bronze chỉ ghi thêm, Silver/Gold thì MERGE.**
- Bronze: mỗi dòng mang `_batch_code` (= run id của Airflow) → **xoá đúng một lô** được, các lô khác không bị ảnh hưởng.
- Silver/Gold: một lô có thể *sửa* dòng cũ (SCD1 ghi đè, SCD2 đóng phiên bản) → không xoá theo lô được, phải **lùi snapshot** về trước lô đó.

**3) Hai cái bẫy khi lùi bằng tay** (pipeline tự rollback thì đã tránh sẵn, xem mục 2):

| Bẫy | Chuyện gì xảy ra | Cách tránh |
|---|---|---|
| **Mốc Silver tính cả quarantine** | Lùi `silver.sales` nhưng quarantine vẫn còn dòng lỗi của lô đó → mốc vẫn ở sau lô → lần chạy sau **bỏ qua** các dòng đúng của lô | Xoá dòng quarantine của đúng các bảng đã lùi, từ thời điểm lô bắt đầu (bước 4.4) |
| **Dim Gold chỉ upsert, không xoá** | Lùi Silver xong, dim Gold vẫn giữ khách/sản phẩm do lô sai tạo ra; fact Gold có mốc ở sau lô nên không nạp lại | Lùi **cả 6 bảng Gold** về trước lô (bước 4.5) |

---

## Chuẩn bị chung (dùng cho mục 4–6)

**Lệnh Trino** (cần `trino` đang chạy; tài khoản `hocvien` có quyền ghi Iceberg, `superset_service` chỉ đọc). Mỗi câu SQL bên dưới chạy bằng:
```powershell
docker compose exec trino trino --server https://localhost:8443 --truststore-path /run/trino-auth/tls/ca.crt --user hocvien --password --execute "<câu SQL>"
```

**Dừng lịch chạy** trước khi lùi, để không có lượt nào chạy chen vào giữa:
```powershell
docker compose exec airflow-scheduler airflow dags pause full_pipeline_DAG
docker compose exec airflow-scheduler airflow dags list-runs -d full_pipeline_DAG --state running   # phải rỗng
```

**Tìm lô** (`batch_code`) và **thời điểm lô bắt đầu** (gọi là `T`):
```sql
SELECT batch_code, min(started_at) AS bat_dau, max(ended_at) AS ket_thuc,
       count(*) AS so_job, count_if(status = 'FAILED') AS so_job_loi
FROM iceberg.audit.etl_run_log
GROUP BY batch_code ORDER BY bat_dau DESC LIMIT 10;
```

**Tìm snapshot cuối cùng trước `T`** của một bảng (vd `silver.sales`):
```sql
SELECT snapshot_id, committed_at, operation
FROM iceberg.silver."sales$snapshots"
WHERE committed_at < TIMESTAMP '<T> UTC'
ORDER BY committed_at DESC LIMIT 1;
```

---

## 2. Pipeline lỗi giữa chừng: không cần lùi gì

Silver và Gold **tự trả bảng về snapshot trước khi ghi** khi kiểm tra DQ fail hoặc khi ghi lỗi ([silver_runner.py](../../src/transform/silver_runner.py) bước 6–8, [gold_runner.py](../../src/serving/gold_runner.py)). Quarantine được ghi **sau cùng**, sau khi Silver đã qua kiểm tra, nên bẫy 1 không xảy ra. Bronze ghi một lần duy nhất (Iceberg commit nguyên tử): hoặc đủ, hoặc không có gì.

Việc cần làm:
1. Đọc lỗi: Airflow → task đỏ → Log; hoặc `SELECT target_table, error_message FROM iceberg.audit.etl_run_log WHERE status = 'FAILED' ORDER BY started_at DESC LIMIT 5`.
2. Sửa nguyên nhân (thiếu RAM, mất kết nối, dữ liệu vi phạm DQ-06/07/08…).
3. Airflow → task lỗi → **Clear** (chạy lại từ task đó), hoặc trigger lại `full_pipeline_DAG`. Mốc chưa đổi nên job đọc lại đúng phần chưa nạp.

## 3. Nguồn sửa dữ liệu của một khoảng ngày đã nạp

Đã có quy trình đầy đủ: [lenh-van-hanh-giam-sat.md mục 5](../lenh-van-hanh-giam-sat.md#5-chạy-bù--xử-lý-lại-một-khoảng-ngày-backfill). Tóm tắt: trigger `full_pipeline_DAG` kèm `from_date` / `to_date`; Bronze đọc lại khoảng ngày đó (ghi thêm, `load_mode = 'reload'`), Silver/Gold tự MERGE bản mới hơn.

Dùng mục này khi **dữ liệu mới đúng hơn dữ liệu cũ**. Nếu dữ liệu đã nạp là **rác** (cần xoá đi chứ không phải ghi đè) thì dùng mục 4.

## 4. Lùi một lô đã nạp sai

Vd: lô `manual__2026-12-09T14:57:23+00:00` nạp nhầm file CSV của ngày khác, hoặc một bug ở Silver làm sai cột `quantity`.

| Bước | Làm gì | Vì sao |
|---|---|---|
| 4.0 | Dừng lịch chạy, tìm `batch_code` và `T` (phần Chuẩn bị) | Không để lượt khác chạy chen |
| 4.1 | Ghi lại số dòng hiện tại của các bảng sẽ đụng tới | Để so sau khi lùi |
| 4.2 | **Sửa nguồn trước** nếu lỗi nằm ở nguồn: CSV thì sửa / chuyển file sai ra khỏi `data/<bảng>/`; Oracle thì sửa dòng | Lùi xong, lần chạy sau sẽ đọc lại nguồn; nguồn còn sai thì nạp lại sai |
| 4.3 | **Bronze** (chỉ khi dữ liệu Bronze của lô là sai; bug ở Silver/Gold thì bỏ qua bước này): `DELETE FROM iceberg.bronze.<bảng> WHERE _batch_code = '<batch_code>'` cho từng bảng của lô | Xoá đúng lô, mốc Bronze tự lùi về trước lô |
| 4.4 | **Silver**: với từng bảng Silver bị ảnh hưởng, tìm snapshot trước `T` rồi `CALL iceberg.system.rollback_to_snapshot('silver', '<bảng>', <snapshot_id>)`. **Quarantine**: `DELETE FROM iceberg.quarantine.silver_rejects WHERE table_rejects IN ('<bảng>', ...) AND _quarantined_at >= TIMESTAMP '<T> UTC'` | Bẫy 1: phải xoá dòng lỗi từ `T` để mốc Silver lùi theo |
| 4.5 | **Gold**: lùi **cả 6 bảng** (`dim_date`, `dim_customers`, `dim_products`, `dim_stores`, `fact_sales`, `agg_customer_segment`) về snapshot trước `T`, cùng lệnh `rollback_to_snapshot('gold', ...)` | Bẫy 2 |
| 4.6 | Kiểm tra: số dòng về đúng mức trước lô; mốc lùi về trước `T` (câu SQL bên dưới) | |
| 4.7 | Sửa nguyên nhân (code / nguồn), `airflow dags unpause full_pipeline_DAG`, trigger 1 lượt | Bronze đọc lại phần đã xoá, Silver/Gold xử lý lại |
| 4.8 | Sau lượt chạy: mọi task SUCCESS, `dq_check_results` của lô mới PASS, số dòng hợp lý | |

Kiểm tra mốc sau bước 4.5 (phải nhỏ hơn `T`):
```sql
SELECT 'bronze.sales' AS bang, _source_system, max(_ingested_at) AS moc FROM iceberg.bronze.sales GROUP BY 2
UNION ALL SELECT 'silver.sales', _source_system, max(_ingested_at) FROM iceberg.silver.sales GROUP BY 2
UNION ALL SELECT 'quarantine.sales', _source_system, max(_ingested_at) FROM iceberg.quarantine.silver_rejects WHERE table_rejects = 'sales' GROUP BY 2
UNION ALL SELECT 'gold.fact_sales', _source_system, max(_silver_updated_at) FROM iceberg.gold.fact_sales GROUP BY 2;
```

Lưu ý:
- **Lô sau lô sai** (nếu có) cũng bị lùi khỏi Silver/Gold, nhưng không mất: Bronze vẫn giữ chúng nên bước 4.7 nạp lại.
- **Không xoá** `audit.etl_run_log` và `audit.dq_check_results`: đó là lịch sử, lô sai vẫn phải còn dấu vết.
- Lùi nhầm thì vẫn cứu được: `rollback_to_snapshot` và `DELETE` chỉ tạo snapshot mới; snapshot cũ còn đến khi bị dọn (expire). Lùi lại về snapshot trước lúc mình lùi.
- Không có Trino: dùng Spark SQL `CALL lakehouse.system.rollback_to_snapshot('silver.sales', <snapshot_id>)` (cách chạy script Spark: [lenh-van-hanh-giam-sat.md mục 4, cách 2](../lenh-van-hanh-giam-sat.md#cách-2--script-spark-xoá-cả-loạt-cách-đã-dùng-ngày-2911)).

## 5. Dựng lại toàn bộ một bảng Silver

Dùng khi sửa logic `transform` / luật DQ của một bảng và muốn tính lại **từ đầu** trên toàn bộ Bronze (vd đổi cách chuẩn hoá `zip_code` của customers).

1. Dừng lịch chạy.
2. `DELETE FROM iceberg.silver.<bảng>` và `DELETE FROM iceberg.quarantine.silver_rejects WHERE table_rejects = '<bảng>'` → mốc Silver của bảng trống → lần chạy sau đọc **toàn bộ** Bronze của bảng đó. Bảng SCD2 dựng lại đủ lịch sử, vì Bronze giữ mọi phiên bản.
3. Gold:
   - Bảng master (customers / products / stores): `DELETE FROM` dim tương ứng (và `agg_customer_segment` nếu là customers). Dim chỉ upsert nên dòng cũ sai không tự mất.
   - `sales`: `DELETE FROM iceberg.gold.fact_sales` và `agg_customer_segment`. Lưu ý BR-05: giá trong fact được chụp lúc dòng nạp lần đầu, dựng lại thì **mọi dòng chụp theo giá hiện tại** của sản phẩm. Chỉ muốn giữ giá cũ thì đừng xoá fact; khi đó fact tự MERGE các dòng Silver mới hơn.
4. Bỏ dừng, trigger `full_pipeline_DAG`. Bronze không có gì mới (SKIPPED), Silver đọc lại toàn bộ bảng đó, Gold dựng lại.
5. Kiểm tra số dòng Silver = số khoá (hoặc số phiên bản) mong đợi; DQ của lô PASS.

Khối lượng: sales khoảng 1 triệu dòng, chạy lại mất khoảng 20 phút; nên tắt Trino/Superset trong lúc chạy để dành RAM.

## 6. Xử lý dòng lỗi trong quarantine

Dòng lỗi **không cần chạy lại tay**. Sửa ở nguồn thì pipeline tự lấy lại:

| Nguồn | Sửa thế nào | Vì sao pipeline nhận |
|---|---|---|
| Oracle | `UPDATE` dòng sai (kèm `updated_at = SYSTIMESTAMP`) | `updated_at` mới hơn mốc → Bronze nạp lại dòng → Silver xử lý |
| CSV | Thả file sửa mang **ngày mới** vào `data/<bảng>/` | File có ngày mới hơn mốc `_file_date` |

Sau lượt chạy kế tiếp, kiểm tra dòng lỗi **chưa được sửa** (vd sales; khoá của dòng lỗi lưu dạng JSON trong `_source_key`):
```sql
SELECT q._source_system, q._source_key, q._error_code, q._error_reason, q._quarantined_at
FROM iceberg.quarantine.silver_rejects q
WHERE q.table_rejects = 'sales'
  AND NOT EXISTS (
      SELECT 1 FROM iceberg.silver.sales s
      WHERE s._source_system = q._source_system
        AND s.order_number   = json_extract_scalar(q._source_key, '$.order_number')
        AND s.line_item      = CAST(json_extract_scalar(q._source_key, '$.line_item') AS integer)
        AND s._ingested_at   > q._ingested_at)
ORDER BY q._quarantined_at DESC;
```
Dòng đã sửa xong thì **không còn** trong kết quả (đã có bản đúng nạp sau). Cột `_retry_status` trong bảng luôn là `PENDING` (quarantine chỉ ghi thêm, không sửa), nên đừng dựa vào cột này.

## 7. Nhận email cảnh báo thì làm gì

3 cảnh báo chạy **08:00 hằng ngày** trên Superset (pipeline chạy 07:00), gửi email (môi trường hiện tại: Mailpit http://localhost:8025). Đã báo thì 23 giờ sau mới báo lại. SQL của từng cảnh báo ở [infrastructure/superset/canh_bao/](../../infrastructure/superset/canh_bao/), tạo bằng `python infrastructure/scripts/tao_canh_bao_superset.py --env-file .env`. Email có kèm bảng chi tiết (cột `vi_pham = true` là dòng gây báo động).

Vì sao đặt ở Superset mà không làm thêm task trong DAG: nếu Airflow dừng hoặc DAG bị pause thì task cảnh báo cũng không chạy, đúng lúc cần báo nhất. Superset tự chạy theo lịch riêng. Đổi lại, cần `superset`, `superset-worker`, `superset-beat`, `redis`, `trino` đang chạy.

### 7.1 `[DQ] Tỉ lệ dòng lỗi Silver vượt ngưỡng`
Một lô Silver có ≥ 1.000 dòng lỗi, hoặc > 1% với lô ≥ 1.000 dòng.
1. Xem email: bảng nào, lô nào, mã lỗi nào.
2. Phân loại:
   ```sql
   SELECT _error_code, _source_system, count(*) AS so_dong, min(_source_key) AS vd_khoa
   FROM iceberg.quarantine.silver_rejects
   WHERE _batch_code = '<lo_chay>' AND table_rejects = '<bang>'
   GROUP BY 1, 2 ORDER BY so_dong DESC;
   ```
3. Quyết định:
   - **Lỗi rải rác, đúng là dữ liệu sai ở nguồn** → báo bên nguồn sửa → [mục 6](#6-xử-lý-dòng-lỗi-trong-quarantine).
   - **Hầu hết lô dính cùng 1 mã lỗi** (vd toàn bộ DQ-05 vì bảng master chưa nạp, hoặc một luật viết sai) → lỗi hệ thống: sửa nguyên nhân, rồi [mục 4](#4-lùi-một-lô-đã-nạp-sai) (lùi lô) hoặc [mục 5](#5-dựng-lại-toàn-bộ-một-bảng-silver).

### 7.2 `[Freshness] Quá 26 giờ không có dữ liệu sales mới`
1. Pipeline có chạy không? Airflow → `full_pipeline_DAG` có lượt hôm nay không, có bị pause không.
2. Chạy nhưng đọc 0 dòng? `SELECT source_system, status, rows_read, started_at FROM iceberg.audit.etl_run_log WHERE target_table = 'lakehouse.bronze.sales' ORDER BY started_at DESC LIMIT 6`.
3. Nguồn có dữ liệu mới không? CSV: có file ngày mới trong `data/sales/` không. Oracle: `SELECT max("updated_at") FROM LAKEHOUSE.SALES`.
4. Pipeline không chạy → bật lại / chạy bù ([lenh-van-hanh-giam-sat.md mục 5](../lenh-van-hanh-giam-sat.md#5-chạy-bù--xử-lý-lại-một-khoảng-ngày-backfill)). Nguồn không gửi → liên hệ bên nguồn.

Môi trường thử: nguồn không đổ dữ liệu hằng ngày nên cảnh báo này sẽ kêu giữa các lần chạy thử. Tắt alert khi không cần: Superset → Settings → Alerts & reports → gạt Active.

### 7.3 `[Volume] Khối lượng nạp Bronze bất thường`
Lần nạp Bronze gần nhất < 50% hoặc > 200% trung bình 7 lần trước (cần ít nhất 3 lần để so).
- **Ít bất thường**: nguồn gửi thiếu (file cắt ngang, job xuất dữ liệu của nguồn lỗi). Kiểm tra số dòng file CSV / số dòng Oracle theo `updated_at` của ngày đó.
- **Nhiều bất thường**: nguồn gửi trùng hoặc gửi lại lịch sử. Kiểm tra trùng khoá trong lô:
  ```sql
  SELECT order_number, line_item, count(*) FROM iceberg.bronze.sales
  WHERE _batch_code = '<batch_code>' GROUP BY 1, 2 HAVING count(*) > 1 LIMIT 20;
  ```
- Dữ liệu đúng là nhiều / ít (khuyến mãi, ngày lễ) → không làm gì. Dữ liệu sai → [mục 4](#4-lùi-một-lô-đã-nạp-sai).

---

## 8. Diễn tập

**Chưa diễn tập.** Kế hoạch (làm trên stack chính lúc không có lượt chạy nào, hoặc trên [stack thử](stack-thu.md)):

| # | Bước | Kiểm chứng |
|---|---|---|
| 1 | Ghi số dòng các bảng Bronze/Silver/quarantine/Gold | Mốc ban đầu |
| 2 | Tạo lô sai: thả 1 file CSV sales nhỏ (~100 dòng) có lỗi cố ý, chạy `full_pipeline_DAG` | Lô SUCCESS; cảnh báo 7.3 (khối lượng < 50%) phải kêu khi chạy alert, nếu `bronze.sales`/csv đã có ≥ 3 lần nạp trước để so |
| 3 | Lùi lô theo mục 4 | Số dòng về đúng mốc ban đầu; mốc < `T` |
| 4 | Sửa file, chạy lại | Số dòng = mốc ban đầu + lô đúng; DQ PASS |
| 5 | Mục 6: sửa 1 dòng lỗi ở Oracle, chạy lại | Dòng đó biến khỏi kết quả câu SQL mục 6 |

Kết quả sẽ ghi vào biên bản riêng, giống [bien-ban-dien-tap-khoi-phuc.md](bien-ban-dien-tap-khoi-phuc.md).

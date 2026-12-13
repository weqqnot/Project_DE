# Dữ liệu nhóm 2: các ca cần chạy pipeline (11/12/2026)

Dùng cho các ca nhóm 2 trong `bao-cao/kich-ban-kiem-thu.xlsx`: DE-B01, B02, B04, B06, DE-S12, DE-G03 (có kiểm soát), DE-G04,
DO-03 đến DO-06, DO-16, DO-19, PL-06, PL-07. Số kỳ vọng chi tiết: `ket-qua/ky-vong.md`.

| Lượt | Dữ liệu | Ai làm | Ca kiểm |
|---|---|---|---|
| A | Oracle `luot-a/oracle.sql` (updated_at 12/12) + `data/sales/2026-12-12.csv` | Claude nạp dữ liệu, **bạn bấm Trigger** | B01, B02, B06, G03, DO-03, DO-05, DO-16, DO-19, DO-18, PL-06, PL-07 |
| B | không có | bạn bấm Trigger lại ngay sau A | B04, S12, G04 |
| C | `data/sales/2026-12-13.csv` thiếu cột, rồi bản đã sửa | Claude chép file, bạn Trigger rồi Clear | DO-04, DO-06 |

## 0. Sinh file (không cần Docker)

```bash
python testdata/nhom2-1211/sinh_du_lieu.py
```

Kết quả trong `ket-qua/` (không đưa lên git, chạy lại ra y hệt). Cần thư mục `bo-thu-1210/` cùng cấp (mượn hàm sinh dòng).

## 1. Trước lượt A

- Đợi lượt chạy tự động theo lịch @daily (07:00 giờ VN) chạy xong, để dữ liệu thử không bị lượt đó nạp mất.
- Ghi mốc snapshot từng bảng (Claude làm, lưu vào `bao-cao/ket-qua-kiem-thu/moc-truoc-nhom2.txt`).

## 2. Nạp và chạy

Chạy từ thư mục gốc repo, trong Git Bash (`N=testdata/nhom2-1211/ket-qua`):

```bash
# Lượt A
MSYS_NO_PATHCONV=1 docker exec -i oracle-db sqlplus -s "/ as sysdba" < $N/luot-a/oracle.sql   # thấy "da ghi xong" là đạt
cp $N/luot-a/csv/sales/2026-12-12.csv data/sales/
# -> Trigger full_pipeline_DAG, chờ xong

# Lượt B
# -> Trigger full_pipeline_DAG lần nữa, chờ xong

# Lượt C
cp $N/luot-c/thieu-cot/sales/2026-12-13.csv data/sales/
# -> Trigger, chờ Failed (khoảng 5-10 phút vì có 1 lần thử lại)
cp $N/luot-c/da-sua/sales/2026-12-13.csv data/sales/
# -> Airflow: lượt full_pipeline_DAG vừa Failed -> task run_bronze -> Clear (Downstream), chờ xong
```

`oracle.sql` tự kiểm tra trước khi ghi: chưa ghi lượt A, Oracle chưa có dòng updated_at >= 12/12,
5 sản phẩm 820001-820005 còn đúng 1 phiên bản với giá như lúc sinh. Sai điều kiện nào thì dừng, Oracle giữ nguyên.

## 3. Cảnh báo Superset

Ba cảnh báo đang để lịch **mỗi phút** (`* * * * *`); có lẽ đổi để thử ở bộ 2 rồi chưa đặt lại. Script gốc
`infrastructure/scripts/tao_canh_bao_superset.py` đặt `0 8 * * *`.
Sau khi kiểm xong DO-16 / DO-19 nên đặt lại bằng `python infrastructure/scripts/tao_canh_bao_superset.py --env-file .env --tao-lai`.

## 4. Dọn dẹp (khi bạn muốn)

- Oracle: `99-don-dep.sql`.
- CSV: xoá `data/sales/2026-12-12.csv` và `data/sales/2026-12-13.csv`.
- Lakehouse: lùi từng bảng về snapshot trong `moc-truoc-nhom2.txt` (`CALL lakehouse.system.rollback_to_snapshot`,
  chạy bằng `infrastructure/scripts/chay_spark_sql.py`).

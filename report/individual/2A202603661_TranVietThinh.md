# Báo cáo cá nhân — Lab 19: Lakehouse và quản lý dữ liệu AI có phiên bản

## 1. Thông tin

- **Họ và tên:** Trần Việt Thịnh
- **MSSV:** 2A202603661
- **Lớp:** K5 · L3/L4 · Track2 · Day19
- **Repo bài nộp:** [K5-L3L4-Track2-DAY19-TranVietThinh-2A202603661-Lakehouse-AI-Data](https://github.com/ThinhTran-codee/K5-L3L4-Track2-DAY19-TranVietThinh-2A202603661-Lakehouse-AI-Data)
- **Các commit theo milestone:**
  - M1: `804ce38`
  - M2: `9227889`
  - M3: `4736b3f`
  - M4: `158fe5a`
  - M5: `2e2a995`
  - Stretch S1: `dacb069`
- **Python, hệ điều hành và phiên bản dependency thực tế:**
  - Hệ điều hành: Microsoft Windows 10 (`NT 10.0.19045.0`)
  - Python: `3.12.0` (trong môi trường ảo `.venv`)
  - Dependencies: `pytest==8.4.2`, `numpy==2.0.2`

---

## 2. Tóm tắt cách làm

Trong Lab 19, toàn bộ bài làm được triển khai trong [template.py](../../lab/src/template.py) (không chỉnh sửa bất kỳ file khóa nào trong `FROZEN.sha256`, kết quả kiểm tra `python lab/tools/check_frozen.py` đạt `FROZEN OK: 17/17 protected files match.`). Quy trình triển khai được chia nhỏ và commit tuần tự theo từng milestone (M1 → M2 → M3 → M4 → M5 → Stretch S1):

- **Ghim phiên bản và Time Travel (M1):** Xây dựng hợp đồng tái lập (`run_manifest.json`) ghim đồng thời `snapshot_id`, `model_id`, `dimension`, `prompt_version`, `index_version`, cho phép truy ngược chính xác dữ liệu quá khứ mà không làm rollback bảng hiện tại.
- **Tách biệt Read-Only Direct Path và Catalog Control Plane (M2):** Đối chiếu đọc trực tiếp qua file `metadata.json` (bị chặn ghi bằng `PermissionError`) với đọc/ghi atomic qua `LocalIcebergCatalog`.
- **Vòng đời xóa logic và xóa vật lý (M3):** Tách chunk thu hồi vào một data file riêng để quan sát đủ 3 pha: `logical_delete` → `expire_snapshots(keep_last=1)` → `remove_orphan_files()`.
- **Tái sử dụng vector theo content hash (M4):** Dùng khóa tổng hợp `(chunk_hash, model_id, dimension)` để chỉ tính lại vector cho những chunk có nội dung đổi và giữ song song vector `64d` / `128d` khi cutover.
- **Tối ưu quét file ở tầng Manifest (M5):** Phân vùng dữ liệu bằng `bucket(4, depot_id)` và `truncate(2, region)` theo từng bưu cục để loại bỏ sớm các file không liên quan trước khi đọc.
- **Nâng cấp Iceberg v2 → v3 (Stretch S1):** Nâng cấp metadata in-place lên `format-version: 3`, kích hoạt `_row_id` và xóa logic bằng sidecar mô phỏng Puffin Deletion Vector trong khi vẫn Time Travel được cả snapshot v2 và v3.

**Giới hạn của môi trường mô phỏng:**
- `lakehouse_engine.py` mô phỏng kiến trúc Apache Iceberg v2/v3 bằng JSON/JSONL trên filesystem cục bộ (CAS qua khóa cục bộ và `os.replace`, `bucket` dùng MD5 thay vì Murmur3, sidecar xóa v3 là JSON thay vì tệp Puffin nhị phân chuẩn), không tạo bảng Iceberg chuẩn để DuckDB/Spark mở trực tiếp.
- `DeterministicMrlEmbedder` là test double tạo vector xác định từ hash token bằng NumPy (chuẩn hóa L2 và cắt prefix) nhằm kiểm tra chính xác số lần gọi embedder, không tải model Qwen thật hay tạo embedding ngữ nghĩa.

---

## 3. Kết quả và bằng chứng

- Code bài làm: [lab/src/template.py](../../lab/src/template.py)
- Log kiểm thử Core (8/8 passed): [lab/results/pytest-core.txt](../../lab/results/pytest-core.txt)
- Log kiểm thử Edge & Frozen (20/20 passed): [lab/results/pytest-edge.txt](../../lab/results/pytest-edge.txt)
- Log kiểm thử Stretch S1 (2/2 passed): [lab/results/pytest-stretch.txt](../../lab/results/pytest-stretch.txt)
- Run manifest xuất từ M1: [lab/results/run_manifest.json](../../lab/results/run_manifest.json)

### M1 — Time Travel và Run Manifest
- **Commit:** `804ce38` · **Hàm:** `build_run_manifest`, `run_time_travel_proof` trong [template.py](../../lab/src/template.py)
- **Lệnh kiểm tra:** `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v` → **2/2 PASSED** (xem tổng hợp trong [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát & giải thích:**
  - Nạp `logix_corpus_v1.json` (8 chunks, gắn `chunk_hash`) tạo `snap_v1 = 1001` và xuất [run_manifest.json](../../lab/results/run_manifest.json) ghim `snapshot_id = 1001`, `model_id = "Qwen3-Embedding-0.6B-LocalZeroKey"`, `dimension = 64`, `prompt_version = "ops-assistant-v2.3"`, `index_version = "cosine-mrl64-v1"`.
  - Cập nhật `logix_corpus_v2_update.json` qua `replace_rows_by_key` tạo `snap_v2 = 1002`.
  - Khi đọc ngược từ `run_manifest.json` với `table.read_rows(snapshot_id=1001)`, `CHUNK-COD-01A` trả về đúng nội dung cũ chứa `"1.5%"` (cùng 8 `historical_chunk_hashes`), trong khi `table.read_rows()` (latest) trả về nội dung mới chứa `"2.0%"`. Con trỏ `table.current_snapshot_id` vẫn giữ ở `1002` (`read_did_not_rollback = True`), chứng minh Time Travel là thao tác đọc bất biến, không rollback bảng.

### M2 — Direct Path và Catalog
- **Commit:** `9227889` · **Hàm:** `run_direct_vs_catalog_drill` trong [template.py](../../lab/src/template.py)
- **Lệnh kiểm tra:** `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m2" -v` → **1/1 PASSED** (xem [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát & giải thích:**
  - `DirectPathTableReader(table.metadata_path)` đọc trực tiếp được đủ `8` dòng (`direct_read_count = 8`), nhưng khi thử gọi `write_rows(...)` bị chặn ngay bằng `PermissionError` (`direct_write_blocked = True`).
  - Mở bảng qua `catalog.load_table("logix.policy_chunks")` và `append_rows([extra_chunk])` thành công, số dòng tăng lên `9` (`catalog_count_after_write = 9`) và snapshot tăng lên (`catalog_snapshot_advanced = True`). Điều này khẳng định mọi thao tác ghi atomic phải đi qua Catalog (Control Plane) để đảm bảo kiểm tra phiên bản CAS.

### M3 — Delete-But-Still-There
- **Commit:** `4736b3f` · **Hàm:** `run_delete_but_still_there_drill` trong [template.py](../../lab/src/template.py)
- **Lệnh kiểm tra:** `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m3" -v` → **2/2 PASSED** (xem [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát & giải thích:**
  - **Sau `logical_delete(["CHUNK-RECALL-01"])`:** `present_in_latest = False` (ẩn khỏi bản mới nhất), nhưng `present_in_prior_snapshot = True` (vẫn đọc được qua `snap_before_delete`) và file vật lý vẫn còn trên đĩa (`physical_file_exists_after_delete = True`).
  - **Sau `expire_snapshots(keep_last=1)`:** Đọc `snap_before_delete` qua Catalog ném `KeyError` (`prior_snapshot_readable_after_expire = False`), tuy nhiên file vật lý vẫn chưa bị xóa (`physical_file_exists_after_expire_before_orphan = True`).
  - **Sau `remove_orphan_files()`:** File không còn snapshot sống nào tham chiếu mới bị xóa vật lý khỏi đĩa (`physical_file_exists_after_orphan_cleanup = False`, `removed_orphan_files` chứa đúng file `data/part-*.jsonl` của chunk thu hồi).

### M4 — Hash-Keyed Incremental Re-Embed
- **Commit:** `158fe5a` · **Hàm:** `reembed_incremental` trong [template.py](../../lab/src/template.py)
- **Lệnh kiểm tra:** `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m4" -v` → **2/2 PASSED** (xem [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát & giải thích:**
  - Lượt 1 (v1, 64d): `initial_embed_calls = 8`.
  - Lượt 2 (v2, 64d): Chỉ 2 chunks của `POL-COD-01` thay đổi nội dung (đổi `chunk_hash`), 6 chunks còn lại khớp khóa `(chunk_hash, model_id, dimension)` nên được tái sử dụng → `incremental_embed_calls = 2`.
  - Lượt 3 (cutover v2, 128d): Bảo toàn toàn bộ 10 dòng cũ và tính thêm 8 vector ở `128d` → `cutover_dim128_calls = 8`, `total_embedding_rows = 18`, `has_both_dim64_and_dim128 = True`.

### M5 — Partition Pruning
- **Commit:** `2e2a995` · **Hàm:** `run_partition_pruning_drill` trong [template.py](../../lab/src/template.py)
- **Lệnh kiểm tra:** `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m5" -v` → **1/1 PASSED** (xem [pytest-core.txt](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát & giải thích:**
  - Tạo bảng phân vùng `{"depot_buckets": 4, "region_truncate": 2}`, nhóm 8 chunks theo 4 `depot_id` (`HN-CG`, `HN-DD`, `SG-Q1`, `DN-HC`) và append thành 4 data files riêng (`total_files = 4`).
  - Khi gọi `explain_pruning(region_prefix="HN", depot_id="HN-CG")`, engine lọc trực tiếp từ partition summary ở tầng Manifest: loại bỏ `files_pruned = 3` file, chỉ quét `files_scanned = 1` file và trả đúng `["CHUNK-COD-01A", "CHUNK-COD-01B"]`.

### Stretch S1: v2→v3 (tùy chọn, +5)
- **Commit:** `dacb069` · **Hàm:** `run_v2_to_v3_upgrade_drill` trong [template.py](../../lab/src/template.py)
- **Lệnh kiểm tra:** `.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q -m stretch` → **2/2 PASSED** (xem [pytest-stretch.txt](../../lab/results/pytest-stretch.txt)).
- **Kết quả quan sát & giải thích:**
  - Tạo bảng ở `format_version = 2`, nạp 8 chunks (`snap_v2`), nâng cấp bằng `upgrade_to_v3()` (`format_version_after_upgrade = 3`) rồi xóa `CHUNK-SLA-04B` tạo `snap_v3`.
  - Engine tạo sidecar JSON mô phỏng Puffin Deletion Vector trong `puffin/dv-*.json` (`puffin_dv_created = True`).
  - Time Travel xuyên phiên bản hoạt động chính xác: `snap_v2` đọc được `8` dòng, `snap_v3` đọc được `7` dòng và mọi dòng đều có trường `_row_id` (`row_ids_present = True`).

---

## 4. Quyết định kỹ thuật

- **Quyết định:** Trong `reembed_incremental` (M4), giữ nguyên toàn bộ `existing_embeddings` (`output = list(existing_embeddings)`) và lập chỉ mục tra cứu bằng tập khóa composite `(chunk_hash, model_id, dimension)` thay vì ghi đè theo `chunk_id` hoặc tạo mới danh sách rỗng khi đổi chiều `dimension`.
- **Đầu vào / Đầu ra:** Đầu vào là danh sách chunks mới, danh sách vector hiện có, đối tượng `embedder`, `model_id` và `dimension`; đầu ra là danh sách hợp nhất chứa cả vector cũ lẫn vector mới vừa tính.
- **Đánh đổi (Trade-off):**
  - *Ưu điểm:* Đảm bảo zero-downtime cutover (hệ thống RAG đang phục vụ trên `64d` không bị gián đoạn trong lúc xây chỉ mục `128d`), hỗ trợ rollback nhanh nếu chiều mới không đạt chất lượng và tránh nhúng trùng ngay cả khi hai chunk khác nhau có nội dung giống hệt nhau.
  - *Nhược điểm:* Tốn thêm dung lượng lưu trữ tạm thời (18 dòng thay vì 8 dòng trong bài) và cần một quy trình dọn dẹp (compaction / retention policy) sau khi đã hoàn tất chuyển đổi sang `128d`.
- **Phân biệt production với engine mô phỏng:** Trong production (ví dụ Iceberg + vector store / LanceDB / Qdrant), bảng vector thường lưu dạng cột (Parquet) kèm phân vùng theo `(model_id, dimension)` và xử lý batch trên GPU, trong khi bài lab mô phỏng trên danh sách dict trong bộ nhớ và dùng hash-based test double để tập trung kiểm chứng tính đúng đắn của logic khóa tổng hợp và đếm số lần gọi embedder.

---

## 5. Khó khăn và cách xử lý

1. **Chưa cài đặt môi trường ảo và thư viện ban đầu:**
   - *Hiện tượng:* Khi kiểm tra ban đầu bằng `python -c "import pytest, numpy"`, hệ thống báo `ModuleNotFoundError: No module named 'pytest'`.
   - *Cách xử lý:* Tạo môi trường ảo `.venv` bằng `python -m venv .venv` và cài đúng phiên bản khóa trong `lab/config/requirements.txt` (`pytest==8.4.2`, `numpy==2.0.2`), sau đó chạy toàn bộ lệnh kiểm thử bằng `.\.venv\Scripts\python.exe`.
2. **Đảm bảo kỷ luật commit sạch theo từng milestone:**
   - *Hiện tượng:* Nếu triển khai dồn toàn bộ các TODO cùng lúc sẽ khó đối chiếu commit với từng tiêu chí trong rubric.
   - *Cách xử lý:* Thực hiện tuần tự từng milestone (M1 → M5 → S1), chạy kiểm thử riêng (`-k m1` ... `-k m5`, `-m stretch`), đọc hiểu kết quả rồi commit riêng từng mốc trước khi chuyển sang mốc tiếp theo.

---

## 6. Tự đánh giá và sử dụng AI

### Tự đánh giá đối chiếu [docs/RUBRIC.md](../../docs/RUBRIC.md)
| Tiêu chí | Điểm tối đa | Tự đánh giá | Trạng thái |
|---|---:|---:|---|
| CP1 / M1 — Time Travel và Run Manifest (Bắt buộc) | 25 | 25 | Đạt (2/2 test passed, có `run_manifest.json`) |
| CP2 / M2 — Direct Path và Catalog | 10 | 10 | Đạt (1/1 test passed) |
| CP3 / M3 — Delete-But-Still-There (Bắt buộc) | 25 | 25 | Đạt (2/2 test passed) |
| CP4 / M4 — Hash-Keyed Incremental Re-Embed (Bắt buộc) | 25 | 25 | Đạt (2/2 test passed) |
| CP5 / M5 — Partition Pruning | 15 | 15 | Đạt (1/1 test passed, prune 3/4 file) |
| **Tổng điểm chính** | **100** | **100** | **Đạt đầy đủ điều kiện qua môn (M1, M3, M4)** |
| Stretch S1 — Iceberg v2 → v3 (+5 bonus) | +5 | +5 | Đạt (2/2 stretch test passed) |

### Sử dụng AI và tự kiểm chứng
- **Công cụ AI đã dùng:** Antigravity (trợ lý lập trình AI trong IDE).
- **Mục đích sử dụng:** Tóm tắt cấu trúc repo, giải thích khái niệm Lakehouse (Time Travel vs Rollback, Catalog CAS, 3 pha xóa dữ liệu, khóa composite cho incremental re-embed, partition pruning, Puffin Deletion Vector), gợi ý triển khai từng milestone trong `lab/src/template.py` và hỗ trợ tổng hợp khung báo cáo từ số liệu chạy thật.
- **Cách tự kiểm chứng:** Kiểm tra lại toàn bộ mã nguồn từng milestone trước khi tự tay `git commit` từng mốc, chạy thực tế `check_frozen.py` (`FROZEN OK: 17/17`), smoke test `template.py`, bộ autograder Core (`8/8`), Edge & Frozen (`20/20`) và Stretch (`2/2`), đọc hiểu toàn bộ đầu vào/đầu ra.

---

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn nội bộ của Lab 19: `docs/student_guide.md`, `docs/exercises.md`, `docs/RUBRIC.md`, `docs/RULES.md`, `docs/SUBMISSION.md`.
- Cú pháp đối chiếu DuckDB Iceberg trong repo: `docs/references/duckdb/iceberg_duckdb_reference.sql` và `docs/references/README.md`.

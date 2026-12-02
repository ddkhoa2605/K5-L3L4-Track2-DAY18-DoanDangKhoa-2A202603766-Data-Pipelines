# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Đoàn Đăng Khoa
- MSSV: 2A202603766
- Lớp: K5 · L3/L4 · Track2 · Day18
- Repo bài nộp: https://github.com/ddkhoa2605/K5-L3L4-Track2-DAY18-DoanDangKhoa-2A202603766-Data-Pipelines
- Commit code và log: `819af6597d224344975cae7cff4816fb0066ebef`. M1–M5 nằm chung một commit này; báo cáo được commit sau đó.
- Môi trường: Python 3.13.5, Windows 11, pytest 8.4.2 (.venv)
- Ngày kiểm chứng: 02/12/2026 (GMT+7).
- SHA-256 của `lab/src/template.py` tại thời điểm kiểm chứng: `09b212ae49e03f23e0095c261235c5586e282fb0b4578d45f38b347aa836d7e7`.

## 2. Tóm tắt cách làm

Phần cài đặt nằm trong [template.py](../../lab/src/template.py). Năm milestone lần lượt kiểm tra cách ghi nhận thay đổi, ghi outbox, xử lý replay, giải phóng WAL và kiểm tra schema:

1. **CDC:** tạo replication slot trước lần ghi đầu tiên, sau đó đọc WAL và so sánh với nightly batch.
2. **Outbox:** ghi đơn hàng và sự kiện outbox trong cùng một transaction, rồi định tuyến sự kiện sang topic theo `aggregatetype` với key là `aggregateid`.
3. **Sink:** consumer đọc thông điệp chưa commit, ghi vào sink, chỉ commit offset khi cả batch đã ghi xong. M3 chạy bốn lượt đối chứng, mỗi lượt dùng broker và sink mới.
4. **Vận hành:** diễn tập replication slot bị giữ WAL và kiểm tra tương thích schema `BACKWARD`.

### Phạm vi mô phỏng

M1–M5 chạy độc lập trên engine cục bộ. SQLite trong bộ nhớ mô phỏng dữ liệu nguồn, WAL và replication slot; broker Kafka chạy trong tiến trình; registry lưu danh sách phiên bản schema. Bộ kiểm tra schema chỉ xét trường bắt buộc mới thiếu `default` và việc đổi kiểu trường.

Kết quả áp dụng cho các kịch bản đã thử trong lab. Những vấn đề như lỗi mạng, rebalance, nhiều consumer chạy đồng thời và độ bền trên đĩa nằm ngoài phạm vi này. Engine sắp xếp thông điệp theo LSN để phục vụ thí nghiệm; Kafka thật chỉ giữ thứ tự trong từng partition. Phần Docker/dbt được đọc để đối chiếu cấu hình, chưa chạy stack thật.

## 3. Kết quả và bằng chứng

Log chạy lại: [pytest-core.txt](../../lab/results/pytest-core.txt) (**10 passed**, có tên từng test) và [pytest-edge.txt](../../lab/results/pytest-edge.txt) (**18 passed**). Cả hai lệnh kết thúc với exit code `0`. Số liệu chi tiết bên dưới được lấy từ kết quả gọi trực tiếp các hàm M1–M5 ngày 02/12/2026.

Kiểm tra tính toàn vẹn trả về **`FROZEN OK: 17/17 protected files match.`** Cả 17 tệp khóa đều khớp hash trong manifest được cấp.

Các lệnh đã chạy từ root repo, sử dụng trực tiếp Python trong `.venv` trên PowerShell:

```powershell
.\.venv\Scripts\python.exe lab/tools/check_frozen.py
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -v -p no:cacheprovider
.\.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q -p no:cacheprovider
```

`-p no:cacheprovider` tắt cache của pytest để tránh cảnh báo quyền ghi `.pytest_cache`. Hai log lưu trực tiếp output của các lệnh trên.

Lệnh kiểm tra từng milestone, thay `m1` bằng `m2` đến `m5`:

```bash
python lab/tools/test_lab.py lab/tests/autograder/test_lab.py -k "m1" -v
```

| Milestone | Test core trong log | Trạng thái commit |
|---|---|---|
| M1 | 2 passed | `819af65` (M1–M5 chung một commit) |
| M2 | 3 passed | `819af65` (M1–M5 chung một commit) |
| M3 | 2 passed | `819af65` (M1–M5 chung một commit) |
| M4 | 1 passed | `819af65` (M1–M5 chung một commit) |
| M5 | 2 passed | `819af65` (M1–M5 chung một commit) |

### M1 — Delete Visibility

- Nightly batch trả về 9 vận đơn (`LX-1001` đến `LX-1008` và `LX-HOP-001`). `LX-DEL-001` không còn, và batch không thấy trạng thái `DELIVERY_FAILED` (`batch_saw_delete=False`, `batch_saw_intermediate_failed=False`).
- CDC có 1 sự kiện `op="d"` và 1 tombstone cho `LX-DEL-001`.
- Lịch sử của `LX-HOP-001` trong WAL: `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`.

Batch chỉ đọc trạng thái hiện tại của bảng nên dòng đã xóa cứng và trạng thái trung gian bị ghi đè đều biến mất. CDC đọc log thay đổi nên giữ được từng bước.

### M2 — Transactional Outbox

- Khi tiêm lỗi giữa transaction, số dòng của `cod_shipments` và `outbox_events` là `0` và `0`.
- Khi ghi thành công, hàm trả về `True` và mỗi bảng có 1 dòng.
- Ba sự kiện thử với `aggregateid="LX-KEY-99"` được đưa vào topic `logix.outbox.event.Shipment`, key `LX-KEY-99`, cùng partition `4` và offset lần lượt `0`, `1`, `2`. Payload giữ thứ tự `CREATED → IN_TRANSIT → COD_COLLECTED`; headers gồm `event_id` và `event_type` tương ứng từng sự kiện.

Hai lệnh ghi cùng nằm trong `with db.transaction():`. Khi `fail_after_order=True`, chương trình ném `RuntimeError("Simulated mid-tx failure")` ngay sau khi insert đơn hàng. Transaction rollback nên cả đơn hàng và outbox đều rỗng. Khi chạy thành công, cả hai được lưu cùng nhau.

Dùng `aggregateid` làm key giúp các sự kiện của cùng vận đơn vào cùng partition khi cấu hình topic giữ nguyên. Outbox giữ hai lần ghi ở nguồn nhất quán với nhau; sự kiện được gửi lại vẫn cần được xử lý an toàn ở consumer.

### M3 — Crash-and-Replay Proof

Đầu vào là [logix_cod_events.jsonl](../../lab/raw-data/logix_cod_events.jsonl), gồm 14 thông điệp: 12 sự kiện tạo/cập nhật, 1 delete và 1 tombstone. Topic `logix.public.cod_shipments` có 6 partition, consumer group là `cod-settlement`. Mỗi lượt dùng broker và sink mới; lượt có lỗi crash sau 4 thông điệp và trước khi commit offset, sau đó dùng lại broker, sink và group để replay.

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge, không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge, crash và replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append, không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append, crash và replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Cần tách hai nguồn sai lệch:

- **Do bản thân append:** ngay cả khi không crash, append đã có 12 dòng và 7.850.000 đồng, vì mỗi lần tạo hoặc cập nhật thành một dòng mới, kể cả bản ghi retry trùng của `LX-2002` (`lsn=109`), và lệnh xóa không được áp dụng.
- **Do replay:** so với append không crash, replay thêm đúng 4 dòng (`replay_extra_rows=4`) và 3.050.000 đồng.

Phần COD tăng do replay bằng `500.000 + 850.000 + 1.200.000 + 500.000 = 3.050.000` đồng, ứng với bốn thông điệp đầu theo LSN. So với golden, append baseline đã thừa 7 dòng và 5.200.000 đồng; replay làm mức lệch tăng thêm 4 dòng và 3.050.000 đồng.

Merge cập nhật theo `shipment_id` và kiểm tra LSN để giữ phiên bản mới nhất. Engine còn lưu LSN của lần xóa: nếu nhận lại sự kiện có LSN nhỏ hơn hoặc bằng mốc đó, dòng vẫn được giữ ở trạng thái đã xóa.

Checksum được tính từ JSON của các dòng đã sắp xếp, gồm cả trạng thái và `last_lsn`. Hai lượt merge có cùng checksum, số dòng và tổng COD. Kết quả trả về là `merge_matches_golden=True`, `append_corrupted=True`.

Kiểm thử biên cũng đạt ở các trường hợp sau:

- Crash sau 2 hoặc 8 thông điệp, rồi replay: merge vẫn khớp golden.
- Batch chỉ có tombstone: consumer xử lý xong và commit offset.
- Nhận sự kiện cũ sau bản mới: sink giữ trạng thái có LSN mới hơn.
- Nhận lại sự kiện cũ hoặc cùng LSN sau delete: vận đơn vẫn bị xóa.

### M4 — Replication Slot Hygiene

- Khi connector bị tạm dừng và có tải ghi nhiễu, lag là 50.918 byte, vượt ngưỡng 32.768 byte (`alert_triggered=True`).
- Sau khi resume và phát heartbeat, lag về 0.
- Sau khi drop slot và reclaim, WAL còn giữ là 0 byte.

Thí nghiệm tạo 12 lần ghi nhiễu, mỗi lần có payload 4.096 byte. Engine tính lag từ toàn bộ bản ghi WAL, gồm payload và phần thông tin kèm theo, nên đo được 50.918 byte.

Khi tiếp tục CDC, connector được resume rồi phát heartbeat để tiến vị trí đã xác nhận. Cách này hữu ích khi nguồn vẫn ghi nhiều nhưng bảng được theo dõi ít thay đổi.

Nếu bỏ hẳn lượt CDC, drop slot rồi reclaim sẽ giải phóng WAL đang giữ. Việc drop slot cũng xóa vị trí đọc cũ, nên lần khởi tạo tiếp theo cần có kế hoạch snapshot hoặc đồng bộ lại dữ liệu.

### M5 — Schema Evolution BACKWARD

Đăng ký lần lượt các schema trong [schema_versions.json](../../lab/raw-data/schema_versions.json) trên cùng một registry và subject. `BACKWARD` ở đây có nghĩa schema đọc mới phải đọc được dữ liệu do schema cũ ghi ra, theo tập quy tắc giản lược của lab:

| Schema | Kết quả | Trường vi phạm và lý do |
|---|---|---|
| `v1_baseline` | Chấp nhận, version 1 | — |
| `v2_additive_with_default` | Chấp nhận, version 2 | — |
| `v3_breaking_required_no_default` | Từ chối | `customs_clearance_code`: trường bắt buộc mới, không có default |
| `v4_breaking_type_change` | Từ chối | `cod_amount_vnd`: đổi kiểu từ `int` sang `string` |

Schema bị từ chối trả về `registered_version=None` và không được đăng ký, nên các lần kiểm tra sau vẫn so với version hợp lệ gần nhất. Sau bốn lần thử, registry chỉ có 2 version; cả v3 và v4 được so với v2. Lý do trả về lần lượt là `New required field 'customs_clearance_code' has no default` và `Field 'cod_amount_vnd' changed type from 'int' to 'string'`.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Các tệp tham khảo cho thấy cách cấu hình những thành phần tương ứng với engine của lab:

- [docker-compose.yml](../../docs/references/docker/docker-compose.yml) cấu hình Kafka với hai vai trò `broker,controller` theo KRaft; Postgres đặt `wal_level=logical`, cho phép replication slot và giới hạn `max_slot_wal_keep_size=2GB`.
- [debezium-postgres-connector.json](../../docs/references/docker/debezium-postgres-connector.json) dùng `pgoutput`, `slot.name=logix_cod_slot`, `publication.name=logix_pub` và prefix `logix`. Publication xác định tập bảng cung cấp thay đổi, còn replication slot giữ vị trí đọc đã xác nhận; `table.include.list` cấu hình bộ lọc bảng của connector. Tệp còn khai báo tombstone, heartbeat mỗi 30.000 ms, câu lệnh ghi heartbeat và `signal.data.collection` cho tín hiệu điều khiển.
- Outbox Event Router chỉ áp dụng cho topic outbox qua predicate `isOutboxTable`; định tuyến theo `aggregatetype`, dùng `aggregateid` làm key. Đây là cấu hình tham khảo tương ứng ý tưởng routing trong M2.

Trong [dbt_fct_cod_settlement.sql](../../docs/references/docker/dbt_fct_cod_settlement.sql), `on_schema_change='append_new_columns'` cho phép thêm cột vào bảng đích khi chạy incremental. Điều kiện `where op is not null` loại tombstone trước khi `row_number()` chọn bản ghi mới nhất cho mỗi `shipment_id`. Model merge theo khóa duy nhất để hạn chế ghi trùng và đánh dấu delete bằng `is_deleted`; sink của lab xử lý delete bằng cách xóa dòng.

## 4. Quyết định kỹ thuật

Consumer chỉ commit offset sau khi xử lý xong cả batch. Trong vòng lặp, mỗi thông điệp được ghi vào sink và consumer lưu giá trị lớn nhất của `msg.offset + 1` cho từng partition. Tombstone chỉ được tính vào số thông điệp đã xử lý và offset.

Nếu crash sau khi ghi sink nhưng trước khi commit, consumer đọc lại các thông điệp đó. Đây là cách xử lý at-least-once: sink cần cho cùng kết quả khi nhận lại một sự kiện. M3 cho thấy merge giữ nguyên kết quả sau replay, còn append thêm dòng và cộng lại tiền COD.

Nếu commit trước khi ghi sink, crash có thể khiến consumer bỏ qua dữ liệu chưa ghi. Vì vậy, bài chọn ghi sink trước và chấp nhận replay. Khi triển khai thực tế, cần xử lý thêm lỗi commit, rebalance và kích thước batch.

## 5. Khó khăn và cách xử lý

Hai lệnh pytest ban đầu đều pass nhưng báo `PytestCacheWarning` với `[WinError 5] Access is denied` khi ghi `.pytest_cache/v/cache`. Chạy lại với `-p no:cacheprovider` để tắt cache thì hết cảnh báo, cả 10 test core và 18 test biên/FROZEN vẫn pass.

Tombstone có `value=None`, nên consumer kiểm tra giá trị này trước khi đọc `op`, rồi cập nhật số thông điệp đã xử lý và offset. Test batch chỉ chứa tombstone đã pass.

Với M3, cần chạy thêm append không crash để xác định phần sai lệch do replay. Lượt này có 12 dòng, còn lượt crash/replay có 16 dòng. Test `test_append_control_isolates_replayed_rows` xác nhận replay thêm đúng 4 dòng.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu năm checkpoint với [rubric](../../docs/RUBRIC.md), tôi tự đánh giá phần chức năng đạt **100/100** dựa trên kết quả ở mục 3. M1–M5 nằm chung commit `819af65`, không tách commit theo từng milestone.

### Sử dụng AI

Claude Code hỗ trợ hỏi đáp và hoàn thiện lab cá nhân.

## 7. Tài liệu tham khảo

Tài liệu và mã nguồn trong repo:

- [README.md](../../README.md), [student_guide.md](../../docs/student_guide.md), [CHECKPOINTS.md](../../docs/CHECKPOINTS.md), [exercises.md](../../docs/exercises.md): đề bài và các bước thực hiện.
- [RUBRIC.md](../../docs/RUBRIC.md), [RULES.md](../../docs/RULES.md), [SUBMISSION.md](../../docs/SUBMISSION.md): tiêu chí chấm, quy định và cách nộp.
- [pipeline_engine.py](../../lab/src/pipeline_engine.py): engine mô phỏng được cấp.
- [test_lab.py](../../lab/tests/autograder/test_lab.py), [test_edge_cases.py](../../lab/tests/test_edge_cases.py), [test_frozen.py](../../lab/tests/test_frozen.py): kiểm thử được cấp.
- Dữ liệu tổng hợp trong [raw-data](../../lab/raw-data).
- Cấu hình Docker, Debezium và dbt trong [docs/references](../../docs/references/README.md).


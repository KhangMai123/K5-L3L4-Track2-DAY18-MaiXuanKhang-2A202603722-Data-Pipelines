# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Mai Xuân Khang
- MSSV: 2A202603722
- Lớp: K5-L3B
- Repo bài nộp: [K5-L3L4-Track2-DAY18-MaiXuanKhang-2A202603722-Data-Pipelines](https://github.com/KhangMai123/K5-L3L4-Track2-DAY18-MaiXuanKhang-2A202603722-Data-Pipelines)
- Commit được nộp: Mốc mã nguồn dùng để đo và kiểm thử là `8cdb4f05b18ad210e3f57f49dd3577638f05535f`.
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.13.18, Windows 11 build 26300, pytest 8.4.2. Các lệnh Python dùng môi trường `.venv` của repo.

## 2. Tóm tắt cách làm

Lab dùng ba bài diễn tập để theo dõi dữ liệu từ nguồn tới đích. M1 đọc nhật ký ghi thay đổi (WAL) để so sánh CDC, tức thu nhận thay đổi dữ liệu, với một lượt đọc bảng. M2 ghi vận đơn và sự kiện outbox trong cùng giao dịch, sau đó định tuyến sự kiện theo mã vận đơn. M3 dùng luồng CDC được cấp để chạy bốn lượt Merge và Append, có hoặc không có crash trước khi ghi nhận offset. M4 đo lượng WAL slot còn giữ khi connector tạm dừng. M5 kiểm tương thích schema sự kiện trước khi đăng ký.

Nguồn và đích dùng SQLite trong bộ nhớ, còn WAL, broker Kafka và registry là mô phỏng. Các thử nghiệm đo trạng thái dữ liệu và hành vi replay trong lab. Chúng không đo thông lượng hay độ trễ của một cụm thật.

## 3. Kết quả và bằng chứng

Mã triển khai nằm trong [template.py](../../lab/src/template.py). Từ root repo, chạy các lệnh sau bằng PowerShell.

```powershell
$python = '.\.venv\Scripts\python.exe'
& $python lab/tools/check_frozen.py
& $python lab/src/template.py
& $python lab/tools/test_lab.py lab/tests/autograder -q
& $python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
```

FROZEN khớp **17/17** tệp và smoke kết thúc với exit code `0`. Core đạt **10 passed**, Edge và FROZEN đạt **18 passed**, cả hai nhóm có **0 failed, 0 skipped**. [Log Core](../../lab/results/pytest-core.txt), [log Edge và FROZEN](../../lab/results/pytest-edge.txt).

### M1 — Delete Visibility

Core đạt **2/2**. Batch trả 9 vận đơn, vắng `LX-DEL-001` và không thấy `DELIVERY_FAILED` của `LX-HOP-001`. CDC giữ chuỗi `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED` theo thứ tự WAL. Sự kiện delete của `LX-DEL-001` ở LSN 14 có `op="d"`, `before.shipment_id="LX-DEL-001"` và `after=null`. Sự kiện tombstone đi sau dùng cùng key với `value=null`.

Tăng tần suất đọc bảng có thể ghi nhận thêm trạng thái. Các lần thay đổi xảy ra trọn vẹn giữa hai lượt đọc vẫn có thể bị bỏ lỡ vì mỗi lượt chỉ lấy trạng thái ở thời điểm truy vấn.

### M2 — Transactional Outbox

Core đạt **3/3**. Lần ghi thành công có 1 vận đơn và 1 sự kiện outbox. Khi tiêm lỗi ngay sau insert vận đơn bằng `fail_after_order=True`, cả hai bảng có 0 dòng. Thử định tuyến với vận đơn `LX-QA` cho topic `logix.outbox.event.Shipment`, key `LX-QA` và headers `event_id=evt-qa`, `event_type=ShipmentCreated`.

Tính nguyên tử của giao dịch xử lý rủi ro ghi kép khi chỉ một lần ghi thành công. Key lấy từ `aggregateid` giữ thứ tự sự kiện của một vận đơn trong cùng partition, tức cùng phân vùng của topic.

### M3 — Crash-and-Replay Proof

Core đạt **2/2**. Mỗi lượt có broker, offset và sink độc lập. Lượt crash giữ nguyên sink của lượt đó để xử lý lại các thông điệp chưa commit. Lệnh sau in các chỉ số thực tế cho cả ba vị trí crash.

```powershell
& $python -c "import json, sys; sys.path.insert(0, 'lab/src'); from template import run_crash_and_replay_proof; print(json.dumps({n: run_crash_and_replay_proof(crash_after_n=n) for n in (2, 4, 8)}, indent=2))"
```

| Lượt đối chứng tại mốc 4 | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (Golden Run) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge có crash và replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash (Append Baseline) | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append có crash và replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Append Baseline đã có 12 dòng vì lưu cả các lượt ghi cũ. So trực tiếp hai lượt Append cho thấy replay thêm **4 dòng** và làm tổng COD tăng **3.050.000 VND** ở mốc mặc định. Tại các mốc 2, 4 và 8, Merge vẫn khớp Golden Run, còn Append tăng lần lượt 2, 4 và 7 dòng so với baseline. Ở mốc 8, một thông điệp đã xử lý là sự kiện delete nên Append không thêm dòng cho thông điệp đó.

### M4 — Replication Slot Hygiene

Core đạt **1/1**. Khi connector tạm dừng, 12 lần ghi ngoài publication làm lag tăng lên **50.918 byte**. Cảnh báo bật vì lag vượt ngưỡng **32.768 byte**. Sau resume và heartbeat, lag còn **0 byte**. Sau khi bỏ slot và thu hồi WAL, lượng WAL giữ lại cũng còn **0 byte** trong mô phỏng.

Trên PostgreSQL thực tế, một slot không tiến có thể giữ WAL và làm tăng dung lượng đĩa. Heartbeat giúp connector đang hoạt động xác nhận tiến độ, còn bỏ slot sẽ làm mất mốc đọc của slot đó. Thời điểm giải phóng WAL thực tế phụ thuộc các slot khác và cơ chế checkpoint của PostgreSQL.

### M5 — Schema Evolution BACKWARD

Core đạt **2/2**. Registry đăng ký v1 ở version 1 và v2 ở version 2 vì `cod_fee_vnd` có `default=0`. v3 bị từ chối vì `customs_clearance_code` bắt buộc nhưng thiếu default. v4 bị từ chối vì `cod_amount_vnd` đổi từ `int` sang `string`. Cả hai lượt bị từ chối trả `registered_version=None` và version mới nhất vẫn là 2. Kiểm tra sự tồn tại của khóa `default` bảo toàn các giá trị hợp lệ như `0`.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Cấu hình tham khảo ghép PostgreSQL, Kafka chạy KRaft và Debezium. `pgoutput` giải mã thay đổi, publication quy định các bảng được phát, còn replication slot giữ vị trí đọc. Event Router định tuyến riêng sự kiện outbox, dùng `aggregatetype` cho tên topic và `aggregateid` cho key. Incremental snapshot đọc theo lô nhỏ trong lúc tiếp tục nhận CDC. Các mốc mở và đóng cửa sổ giúp bỏ bản đọc snapshot nếu cùng khóa đã thay đổi trong cửa sổ. [Docker Compose](../../docs/references/docker/docker-compose.yml), [cấu hình connector](../../docs/references/docker/debezium-postgres-connector.json).

Model dbt dùng `append_new_columns` để thêm cột vào bảng đích và giữ cột cũ. Giá trị của cột mới trên dữ liệu lịch sử cần được điền lại riêng nếu báo cáo cần. Điều kiện `op is not null` loại tombstone trước khi xếp hạng theo mã vận đơn và LSN, đồng thời giữ sự kiện `op='d'` để ghi dấu xóa. Phần này được đối chiếu qua mã cấu hình và SQL. [Model dbt](../../docs/references/docker/dbt_fct_cod_settlement.sql).

## 4. Quyết định kỹ thuật

Consumer ghi sink trước khi commit offset của từng partition. Nếu crash giữa hai bước, offset cũ khiến broker giao lại thông điệp. Merge dùng `shipment_id` cùng LSN, tức vị trí thay đổi trong WAL, để thay thế bản ghi đúng thứ tự. Mốc LSN của lần xóa ngăn bản ghi cũ hoặc cùng LSN xuất hiện trở lại. Append luôn ghi thêm một dòng với các thao tác tạo, cập nhật và đọc snapshot nên đo được tác động của việc xử lý lại.

Kafka có thể commit offset đầu vào và đầu ra Kafka trong cùng transaction. Với hệ thống đích bên ngoài, cần phối hợp giao dịch với đích hoặc cơ chế ghi đẳng lũy để replay cho cùng kết quả cuối. [Kafka delivery semantics](https://kafka.apache.org/43/design/design/).

## 5. Khó khăn và cách xử lý

Một ca biên của M3 là crash ngay sau sự kiện delete mà Append bỏ qua. Nếu so Append sau replay với Golden Run của Merge, chương trình có thể báo sai rằng replay làm lệch dữ liệu, dù hai lượt Append có cùng số dòng và SHA-256. Sau khi chuyển phép so sánh sang Append Baseline, ca delete đầu tiên trả `replay_extra_rows=0` và `append_corrupted=False`. Lượt mặc định vẫn tăng 4 dòng.

Kiểm thử bổ sung cũng kiểm tra hai ranh giới khác. Savepoint giúp M2 rollback đúng cặp ghi khi giao dịch cha bắt lỗi và vẫn tiếp tục. M5 lưu một bản sao schema khi đăng ký để thay đổi dictionary đầu vào sau đó không làm đổi schema đã lưu.

## 6. Tự đánh giá và sử dụng AI

CP0 đạt kiểm tra môi trường. CP1–CP5 có đủ bằng chứng kỹ thuật tương ứng với **15/15, 20/20, 35/35, 15/15 và 15/15** theo [rubric](../../docs/RUBRIC.md). Kết quả M3 đáp ứng cả hai điều kiện bắt buộc. Bằng chứng áp dụng cho dữ liệu và engine mô phỏng của lab. Kết quả vận hành cụm thật chưa được đo.

AI hỗ trợ kiểm thử code các CP cũng như đối chiếu kết quả.

## 7. Tài liệu tham khảo

- [Hướng dẫn Lab 18](../../docs/student_guide.md) và [giới hạn mô phỏng](../../docs/references/README.md) cho contract và cách tái lập.
- [PostgreSQL logical decoding](https://www.postgresql.org/docs/18/logicaldecoding-explanation.html) và [replication slots](https://www.postgresql.org/docs/18/view-pg-replication-slots.html) cho WAL, LSN và slot.
- [Debezium PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html), [Outbox Event Router](https://debezium.io/documentation/reference/transformations/outbox-event-router.html) và [DBLog](https://arxiv.org/html/2010.12597) cho envelope, định tuyến và cửa sổ snapshot.
- [Thiết kế Apache Kafka](https://kafka.apache.org/43/design/design/) cho offset và cơ chế giao thông điệp.
- [Schema Registry compatibility](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html) và [dbt incremental models](https://docs.getdbt.com/docs/build/incremental-models) cho tương thích schema và thay đổi cột.

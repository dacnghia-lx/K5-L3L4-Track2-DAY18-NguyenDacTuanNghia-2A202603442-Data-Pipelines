# Báo cáo cá nhân — Lab 18 Data Pipelines

Nguyễn Đắc Tuấn Nghĩa · MSSV 2A202603442 · K5, L3/L4, Track 2

[Repo bài nộp](https://github.com/dacnghia-lx/K5-L3L4-Track2-DAY18-NguyenDacTuanNghia-2A202603442-Data-Pipelines) · Phiên bản code đã kiểm tra `b6188e1` · Windows 11 (build 26200), Python 3.12.10, pytest 8.4.2.

## Cách làm và bằng chứng

Trong bài mô phỏng, mỗi lần nguồn thay đổi một vận đơn, SQLite ghi lại thao tác vào bảng WAL. Một sự kiện nghiệp vụ có thể được ghi vào outbox trong cùng transaction với vận đơn. Router dùng mã vận đơn làm key khi gửi sang broker. Riêng thí nghiệm replay nạp cùng một tệp CDC vào bốn broker độc lập để so sánh hai cách ghi sink. SQLite và broker cục bộ chỉ mô phỏng các hành vi cần đo trong bài.

Các kiểm tra M1–M5 chạy bằng `python lab/tools/test_lab.py lab/tests/autograder -k mN -q`, thay N bằng số milestone. Tên và kết quả của từng test nằm trong [log core](../../lab/results/pytest-core.txt). Các ca biên, kiểm tra watermark và FROZEN nằm trong [log edge](../../lab/results/pytest-edge.txt). Cả hai bộ kiểm tra chạy trên [cùng phiên bản code](../../lab/src/template.py).

### M1 — Bản ghi bị xóa và trạng thái trung gian

Sau ba lần cập nhật và một lần xóa, batch trả về 9 vận đơn. LX-DEL-001 đã biến mất. LX-HOP-001 chỉ còn trạng thái COD_COLLECTED. Đọc từ slot ở LSN 0 cho thấy đủ chuỗi CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED. Tại LSN 14, sự kiện xóa giữ dòng cũ trong `before`, còn `after` rỗng. Thông điệp kế tiếp cùng key là tombstone có `value=None`. Commit `dca0486`, 2 test đạt.

### M2 — Transactional outbox

Ca thành công ghi một vận đơn và một sự kiện outbox. Ca tiêm lỗi ngay sau khi insert vận đơn để lại 0 dòng ở cả hai bảng. Nếu lần ghi đầu đã commit riêng, rollback lần hai sẽ không thể thu hồi vận đơn. Router gửi payload đã giải mã tới `logix.outbox.event.Shipment`, đặt `event_id` và `event_type` trong headers. Ba trạng thái liên tiếp của LX-KEY-99 dùng chung key nên vào cùng partition theo thứ tự gửi. Commit `627db47`, 3 test đạt.

### M3 — Crash trước khi commit offset

Mỗi lượt dưới đây bắt đầu với một sink rỗng. Ở hai lượt có crash, consumer đã xử lý bốn thông điệp đầu khi lỗi xảy ra. Consumer khởi động lại với cùng group và cùng sink, đọc tiếp từ offset đã commit gần nhất.

| Sink và điều kiện | Số dòng | Tổng COD (đồng) | SHA-256 của snapshot |
|---|---:|---:|---|
| Merge, chạy liền | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge, có replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append, chạy liền | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append, có replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Ngay cả khi chạy liền, append giữ nhiều phiên bản của một vận đơn và bỏ qua delete. Điều đó giải thích 7 dòng và 5.200.000 đồng chênh so với golden. So sánh hai lượt append mới cô lập được ảnh hưởng riêng của replay: thêm 4 dòng và 3.050.000 đồng. Hai lượt merge khớp cả checksum của toàn bộ snapshot. Commit `703b003`, 2 test core đạt. Bộ edge còn thử crash sau 2 và 8 thông điệp.

### M4 — WAL khi connector tạm dừng

Sau 12 lượt ghi ngoài publication, slot đang dừng có lag 50.918 byte, vượt ngưỡng 32.768 byte. Khi connector chạy lại, heartbeat đẩy vị trí xác nhận lên và lag về 0 byte. Thao tác drop slot rồi reclaim giải phóng WAL còn giữ, cũng về 0 byte. Heartbeat phù hợp khi còn cần đọc tiếp bằng slot hiện tại. Drop slot bỏ vị trí đọc đó. Commit `8e2f1a2`, 1 test đạt.

### M5 — Kiểm tra BACKWARD

Registry cấp version 1 cho schema gốc và version 2 khi thêm `cod_fee_vnd` với default 0. Schema v3 yêu cầu `customs_clearance_code` nhưng bản ghi cũ thiếu trường này và schema thiếu default. Schema v4 đổi `cod_amount_vnd` từ int sang string. Cả hai bị từ chối và số version đã đăng ký vẫn là 2. Phép kiểm chỉ bao phủ các quy tắc được cài trong lab. Commit `b6188e1`, 2 test đạt.

## Quyết định kỹ thuật và khó khăn

Consumer giữ offset kế tiếp lớn nhất theo từng partition rồi mới commit khi cả batch đã ghi xong. Vì consumer duyệt theo LSN, dùng offset của thông điệp duyệt cuối có thể bỏ sót một offset lớn hơn trong cùng partition. Ghi sink trước giúp tránh mất sự kiện nếu tiến trình dừng giữa hai bước, đổi lại sink phải xử lý được replay. Merge dùng khóa shipment_id và LSN, kể cả watermark của lệnh xóa, để một bản ghi cũ không làm sống lại vận đơn đã xóa.

Ở CP0, lệnh test bằng Python hệ thống báo `No module named pytest`. Tạo môi trường ảo, cài phiên bản từ requirements rồi dùng Python trong môi trường đó đã khắc phục lỗi. Lúc này smoke chạy hết nhưng cả 10 test core của starter đều thất bại. Sau khi hoàn thiện bảy hàm, chạy lại đúng dữ liệu đề cho kết quả trong hai log.

## S1 — Đối chiếu cấu hình tham khảo

[Docker Compose](../../docs/references/docker/docker-compose.yml) dùng Kafka KRaft với một node làm broker và controller. Postgres 18 bật `wal_level=logical` và đặt `max_slot_wal_keep_size=2GB`. Trong mô phỏng, bảng WAL và số byte lag cho phép quan sát tác động của slot dừng mà không cần dựng cụm.

[Connector](../../docs/references/docker/debezium-postgres-connector.json) dùng `pgoutput`, publication `logix_pub`, slot `logix_cod_slot` và topic prefix `logix`. Connector bật tombstone sau delete và cấu hình câu lệnh ghi heartbeat mỗi 30 giây. Bảng `public.debezium_signal` nhận tín hiệu điều khiển snapshot. Predicate chỉ áp dụng Outbox EventRouter cho bảng outbox, chọn topic bằng aggregatetype và key bằng aggregateid như M2.

[Model dbt](../../docs/references/docker/dbt_fct_cod_settlement.sql) dùng `append_new_columns` để bổ sung cột mới vào bảng đích khi chạy incremental. Bộ lọc `where op is not null` loại tombstone trước khi xếp hạng, nhờ đó tombstone không chiếm vị trí của sự kiện delete. Model lấy dòng có LSN mới nhất theo shipment_id để merge và lưu cờ is_deleted, còn sink của M3 xóa dòng và giữ watermark.

## Tự đánh giá và nguồn

CP0 đã kiểm tra trên starter. CP1–CP5 đạt lần lượt 2/2, 3/3, 2/2, 1/1 và 2/2 test core. 18/18 test edge và FROZEN đạt. Hai tiêu chí M3 có số liệu trong bảng đối chứng. Điểm rubric và phần vấn đáp do TA xác nhận.

Phần triển khai và đối chiếu kết quả có hỗ trợ AI. Các số đo lấy từ chương trình và pytest chạy cục bộ. Nguồn dùng trong bài gồm [hướng dẫn](../../docs/student_guide.md), [rubric](../../docs/RUBRIC.md), [dữ liệu CDC](../../lab/raw-data/logix_cod_events.jsonl) và ba tệp cấu hình S1 đã dẫn.

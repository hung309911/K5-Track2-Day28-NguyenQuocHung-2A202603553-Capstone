# Quyết định triển khai

## Nhất quán dữ liệu

- Hàm `snapshot(seed)` sinh văn bản COPY UTF-8 theo thứ tự cố định, dùng đồng hồ mô phỏng. Tài liệu trong `data/documents.json` được biên soạn riêng và có revision SHA-256. Có 8 vùng, 3 phân khúc và 7 nhóm tài liệu.
- Mỗi topic nguồn có đúng một partition. Bronze dùng offset lớn nhất đã ghi cho từng topic. Bỏ tombstone, cô lập envelope sai. Silver chọn offset cao nhất theo khóa rồi bỏ sự kiện delete. Phiên bản Delta của từng bảng được dùng để ràng buộc kết quả contract với Gold. Khi mở rộng nhiều partition cần bổ sung partition vào khóa tiến độ.
- Doanh thu xác nhận là tổng `amount_vnd` của đơn có trạng thái **confirmed hoặc paid**. Một đơn chỉ đóng góp một lần. Phiếu mở có trạng thái `submitted`. Tổng hợp từng bảng con trước khi nối theo tài khoản để tránh nhân số tiền theo số phiếu.
- API đọc Gold tại phiên bản trong `manifests/latest.json`. Publish ghi bảng serving trong một giao dịch PostgreSQL rồi thay manifest. Hai hệ lưu trữ không có giao dịch phân tán. Nếu bị gián đoạn giữa hai thao tác, chạy lại publish cho cùng phiên bản. Mỗi tiến trình pipeline dùng khóa đồng bộ, chỉ triển khai một replica ghi Delta.
- Airflow chạy DAG CDC mỗi phút và DAG tài liệu mỗi 10 phút. Trả 422 làm task dừng ngay. Các lỗi khác được thử lại hai lần. Khi còn phiên bản chưa công bố, Bronze có thể báo còn việc dù lô Kafka mới rỗng, giúp phục hồi sau lỗi giữa các bước.

## Trợ lý và phân quyền

JWT HS256 được kiểm tra ở API và từng MCP. LiteLLM chuyển header riêng theo máy chủ. Truy vấn Qdrant áp điều kiện vai trò và danh mục ngay tại cơ sở dữ liệu, sau đó kết hợp điểm cosine với độ khớp từ trong tiêu đề. Vai trò research chỉ được đọc tài liệu mức viewer. Hai dịch vụ dùng embedding không có quyền dùng mô hình chat.

LangGraph lưu trạng thái theo người dùng và mã hội thoại. Tác vụ có cấu trúc dùng bộ định tuyến tiếng Việt và định dạng số từ kết quả công cụ. Phần tổng hợp chính sách và câu hỏi mở dùng `create_agent` qua LiteLLM, với công cụ tra cứu chỉ đọc khi cần. Khi tổng hợp thất bại, trợ lý có thể trích nguyên văn nguồn an toàn và thông báo rõ. A2A dùng tác vụ riêng với danh sách nguồn. Chỉ một nút trong đồ thị có quyền ghi.

Bước duyệt ràng buộc chữ ký ngắn hạn với hàm băm của cả đề xuất và khóa idempotency. API `/tools/call` không cho ghi trực tiếp để tránh bỏ qua xác nhận. Một analyst có thể đề xuất và xác nhận ở hai lượt tách biệt vì lab có một thành viên. Đây không phải quy trình bắt buộc hai danh tính riêng. Lặp lại trong cùng hội thoại giữ nguyên mã phiếu.

## Kiểm tra chuyên sâu

Các lệnh sau dành riêng cho bộ dữ liệu mẫu. Chạy tuần tự và không chạy đồng thời với `make test`.

| Lệnh | Tác động và cách kiểm tra |
|---|---|
| `python3 tests/airflow_probe.py` | Thêm khách tạm vượt trần, kiểm trạng thái task, sửa, đọc lại, xóa. Cần để scheduler chạy qua ba nhịp. |
| `python3 tests/alert_probe.py` | Dừng pipeline cho tới khi ScrapeDown báo động, sau đó bật lại và chờ hết cảnh báo. |
| `python3 tests/data_probe.py` | Kiểm tra trực tiếp từng bước, gồm replay. Dừng scheduler trước và khởi động lại ngay sau thử nghiệm để hai tiến trình không cùng tiêu thụ lô CDC. |

Để kiểm tra thủ công, mở Airflow, xem DAG `day28_cdc`, rồi đối chiếu sự kiện trong bucket `lake` ở `contracts/`, `quarantine/`, `lineage/`. Dashboard dùng nhịp Bronze thành công để nhận biết pipeline dừng. Thời gian kể từ lần xuất bản chỉ để tham khảo vì nguồn có thể không đổi.

## Phiên bản và giới hạn

Danh sách image và mức RAM nằm trong `compose.yaml`. Tên dịch vụ `vllm-embedding` được giữ cho tương thích. Backend thật là ONNX Runtime CPU với MiniLM đa ngôn ngữ lượng tử hóa AVX2, mean pooling 384 chiều, mạng nội bộ và tệp mô hình gắn chỉ đọc. Máy không có AVX2 cần thay bản ONNX tương thích và checksum. Máy chạy thử dùng runc với container con không mạng, hệ thống tệp chỉ đọc, UID 65534, bỏ capability, cấm nâng quyền, 32 tiến trình, 128 MiB, nửa CPU, timeout 10 giây. Docker socket chỉ được gắn cho runner.

Tên dịch vụ, ảnh chụp và trace trong repo dùng dữ liệu hư cấu. Các khóa nằm ngoài Git. Không đẩy log Compose thô hoặc kết quả `docker compose config` đã nội suy biến môi trường lên GitHub.

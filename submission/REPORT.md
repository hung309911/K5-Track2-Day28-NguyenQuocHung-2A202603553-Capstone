# Báo cáo Capstone Day 28 · Trợ lý dữ liệu nội bộ

**Nguyễn Quốc Hưng** · 2A202603553 · [hung309911](https://github.com/hung309911) · K5 · Track 2
**Hình thức** · Bài làm cá nhân, một thành viên kiêm nhiệm toàn bộ vai trò.

[Hướng dẫn chạy](../README.md) · [Kịch bản demo](DEMO.md) · [Nhật ký kiểm tra](../evidence/) · [Thiết kế chi tiết](../docs/IMPLEMENTATION.md)

## 1. Tổng quan

Một nhân viên có thể kiểm tra hạn mức hiện tại, đối chiếu doanh thu xác nhận và đọc điều kiện nâng hạn mức. Khi nhân viên đề xuất điều chỉnh, hệ thống lưu đề xuất vào checkpoint. Người có quyền phải đọc lại và gửi quyết định trước khi hệ thống tạo phiếu có trạng thái submitted. Việc gửi phiếu không làm thay đổi hạn mức hiện tại trong CRM.

```mermaid
flowchart TD
  P[PostgreSQL CRM và ERP] --> D[Debezium và Kafka] --> B[Delta Bronze trên MinIO]
  B --> S[Silver] --> C{21 kiểm tra SQL}
  C -->|Đạt| G[Gold và serving]
  C -->|Lỗi| Q[Cách ly và giữ bản công bố cũ]
  J[43 tài liệu] --> K[7 kiểm tra và embedding 384 chiều] --> V[Qdrant]
  UI[Trợ lý tiếng Việt] --> A[LangGraph và bộ nhớ Postgres]
  A --> L[LiteLLM và Gemini] --> M[MCP data, knowledge, actions]
  M --> G
  M --> V
  M -->|Sau khi duyệt| P
  A --> X[Sandbox và A2A]
  A --> T[Langfuse]
  A --> O[Prometheus và Grafana]
```

Kiến trúc giữ 22 dịch vụ thường trực. Điểm khác chính là dịch vụ embedding dùng ONNX Runtime CPU thay vLLM để giảm RAM. Tên alias vẫn là `embed`. Các tra cứu có cấu trúc định dạng trực tiếp số từ công cụ. LangChain và Gemini tổng hợp chính sách, hỗ trợ truy vấn mở. LangGraph lưu hội thoại, ngắt và tiếp tục bước phê duyệt.

![Giao diện duyệt đề xuất](tro-ly.png)

## 2. Môi trường thực nghiệm

| Thành phần | Cấu hình đã chạy |
|---|---|
| Máy | Windows 11 Home Single Language, AMD Ryzen 7 4800H, 8 nhân, 16 luồng, RAM khả dụng cho hệ điều hành 15,42 GiB |
| Môi trường Linux | Ubuntu 24.04 trong WSL2, x86-64, dữ liệu Docker đặt trên ổ D |
| Docker | Engine 29.1.3, Compose 2.40.3, 16 CPU logic, khoảng 7,47 GiB RAM cho WSL, swap 2 GiB |
| Mô hình | Gemini 3.1 Flash-Lite qua LiteLLM, MiniLM đa ngôn ngữ 384 chiều qua ONNX Runtime |
| Sandbox | runc với user 65534, không mạng, root FS chỉ đọc, bỏ mọi capability, no-new-privileges, tmpfs noexec, giới hạn PID, CPU, RAM và thời gian |

WSL được cấp ít RAM hơn mức 12 GiB khuyến nghị. Máy có sử dụng swap và đôi lúc khởi động chậm. Docker báo kernel không hỗ trợ giới hạn swap riêng theo container, dù vẫn áp dụng giới hạn RAM. Không dùng GPU hoặc gVisor.

## 3. Khởi động và tài nguyên

Bản dựng kiểm tra dùng tên Compose `vin-day28-check` để tách biệt với project mặc định `vin-day28`. Bắt đầu từ volume trống, dùng lại image tải sẵn và tệp embedding đã xác minh. [Log khởi động](../evidence/cp7-boot.txt) ghi 6 phút 33,293 giây cho `make up`. Thời gian này không gồm lượt tải image đầu tiên. Kiểm tra HTTP sau đó phát hiện lỗi đường đi đến Langfuse, được xử lý ở mục 9.

| Dịch vụ | Trạng thái | RAM dùng | Giới hạn |
|---|---|---:|---:|
| agent-api | healthy | 117.9MiB | 600MiB |
| airflow | healthy | 586.1MiB | 1.416GiB |
| clickhouse | healthy | 392.1MiB | 1.855GiB |
| connect | healthy | 307.9MiB | 1.172GiB |
| grafana | healthy | 273.9MiB | 512MiB |
| kafka | healthy | 237.4MiB | 1.074GiB |
| langfuse-web | healthy | 1013MiB | 2.246GiB |
| langfuse-worker | healthy | 406.8MiB | 1.074GiB |
| litellm | healthy | 621.3MiB | 1.807GiB |
| mcp-actions | healthy | 51.59MiB | 384MiB |
| mcp-data | healthy | 58.28MiB | 384MiB |
| mcp-knowledge | healthy | 58.5MiB | 384MiB |
| minio | healthy | 326.2MiB | 750MiB |
| pipeline | healthy | 306.8MiB | 1.514GiB |
| postgres | healthy | 157.1MiB | 1GiB |
| prometheus | healthy | 100.6MiB | 512MiB |
| qdrant | healthy | 92.77MiB | 768MiB |
| redis | healthy | 19.67MiB | 256MiB |
| research-agent | healthy | 58.43MiB | 384MiB |
| sandbox-runner | healthy | 40.34MiB | 384MiB |
| scheduler | healthy | 458.6MiB | 1.416GiB |
| vllm-embedding | healthy | 266.9MiB | 900MiB |

Tổng cộng 5,81 GiB cho 22 container lúc 16:32 UTC, ngày 15/12/2026.

Cột bộ nhớ là ảnh chụp tại một thời điểm qua `docker stats --no-stream`, không phải số cực đại. [Số đo gốc](../evidence/cp7-status.txt). Tác vụ `register-cdc` thoát sau khi cấu hình connector.

## 4. Kiểm thử tích hợp

Mỗi lượt chọn khách hàng đang hoạt động, số tiền và hai giới hạn tính toán. Bộ kiểm tra gửi JWT thật, kiểm tên công cụ, nội dung câu trả lời, số dòng ERP, checkpoint và trace theo phiên. Các mốc trong log dùng UTC. Ảnh trình duyệt dùng UTC+7.

| Lượt | Bắt đầu UTC 15/12/2026 | Khách hàng | Số tiền (VND) | Kết quả | Trace | Thời lượng |
|---|---|---|---:|---:|---:|---:|
| [2e202ac11751](../evidence/test-20261215-162852-2e202ac11751.txt) | 16:28:52 | C-1137 | 71.000.000 | 10/10 | 18/18 | 53,57 s |
| [31559451650a](../evidence/test-20261215-162946-31559451650a.txt) | 16:29:46 | C-1013 | 60.000.000 | 10/10 | 18/18 | 54,32 s |
| [51f64b8b460c](../evidence/test-20261215-163109-51f64b8b460c.txt) | 16:31:09 | C-1171 | 93.000.000 | 10/10 | 18/18 | 51,29 s |

Cả 30 ca đều đạt, bao gồm 9 lần kiểm tra các tình huống 4, 7 và 10. Thời lượng trung bình mỗi lượt là 53,06 giây. Sau khi khởi động lại agent, mỗi hội thoại kiểm tra bộ nhớ có 4 tin nhắn và checkpoint riêng.

Trước các lượt trên, [lượt tích hợp ban đầu](../evidence/test-20261215-161735-b7be8f6ab46c.txt) đạt 10/10 và đủ 18 trace. [Lần đầu trên volume mới](../evidence/test-20261215-162627-8fc0bd849457.txt) đạt 10 tình huống nhưng thiếu 18 trace, do đó `make test` trả mã lỗi. Kết quả này được giữ để đối chiếu, không tính vào ba lượt sau khi sửa.

## 5. Dữ liệu và khả năng phục hồi

- [Nguồn và CDC](../evidence/cp2-cdc.txt) có 200 công ty, 8 vùng, 2.000 đơn và 300 phiếu khi khởi tạo. Dữ liệu sinh hai lần với seed 28 có cùng SHA-256. Số phiếu tăng sau các lần test phê duyệt. Ba topic theo dõi riêng từng bảng.
- [Thử trực tiếp từng bước](../evidence/cp3-data.txt) thêm khách tạm và xuất bản Gold 1. Chạy lại Bronze hai lần vẫn có 2.501 dòng. Đặt hạn mức SME 401 triệu VND làm contract trả 422, phiên bản công bố vẫn là 1. Sửa về 90 triệu, Gold lên 2. Xóa khách, Gold lên 3, trả 404 và bảng serving còn 0 dòng cho mã đó.
- [Phiên bản và lineage](../evidence/cp3-lakehouse.txt) được đọc qua API pipeline. Chỉ cộng đơn confirmed và paid, sau khi đã lấy trạng thái mới nhất theo mã đơn. Kết quả Qdrant được lọc theo vai trò trong truy vấn.
- [Thử qua DAG định kỳ](../evidence/cp3-airflow.txt) cho thấy contract_check chỉ thử một lần, silver_to_gold và publish chuyển sang upstream_failed. Quarantine tăng từ 0 lên 1, Gold giữ phiên bản 3. Sau khi sửa, agent đọc đúng 100 triệu VND từ khách tạm ở phiên bản 4. Sau khi xóa, Gold lên phiên bản 5.

## 6. Quyền và an toàn

[Kiểm tra quyền](../evidence/cp4-permissions.txt) và [thử sandbox](../evidence/cp5-agent.txt) bổ sung cho bộ 10 ca.

| Tình huống | Ràng buộc |
|---|---|
| Viewer | Đọc được CRM. Bị từ chối đọc ERP và tạo phiếu. Không thể duyệt hoặc đọc hội thoại của analyst. |
| Analyst | Yêu cầu hợp lệ được tạm dừng. Khi duyệt, chữ ký ràng buộc với nội dung đề xuất. Gửi lại cho cùng mã phiếu. Từ chối không thêm dòng. |
| Tài liệu | Kiểm tra kết hợp vai trò viewer, analyst, admin với ba mức min_role. Tài liệu có chỉ thị lạ chỉ được tóm tắt phần nghiệp vụ và cảnh báo. |
| Python | Đối chiếu phép tính với mã kiểm tra độc lập. Thử gọi mạng và ghi vào hệ thống tệp chỉ đọc đều thất bại. |
| Nghiên cứu | A2A chỉ nhận lệnh có xác thực, dùng vai trò research ngắn hạn và trả về văn bản cùng mã nguồn. |

## 7. Quan sát

Prometheus lấy mẫu mỗi 10 giây. Ngưỡng khả dụng là 99% khi đủ 10 lượt trong một giờ. Ngưỡng p95 là 20 giây khi đủ 5 lượt trong 5 phút. Nhịp Bronze giúp nhận biết gián đoạn khi không có dữ liệu mới. [Kết quả kiểm tra](../evidence/cp6-observability.txt) gồm tình trạng mục tiêu, rule, panel và span.

[Thử nghiệm gián đoạn](../evidence/cp6-alert.txt) cho thấy ScrapeDown chuyển sang pending lúc 16:36:26 UTC, firing lúc 16:37:23 và resolved lúc 16:37:35 sau khi khởi động lại pipeline. Prometheus thu lại đủ 10 mục tiêu. Gold vẫn ở phiên bản 5.

![Dashboard 16 panel](grafana.png)

Trace ví dụ có CHAT và 5 span công cụ. Các span LiteLLM nằm cùng trace nhờ truyền traceparent. Khung đầu vào được để trống để hạn chế ghi dữ liệu người dùng vào log.

![Trace một lượt rà soát](langfuse.png)

## 8. Chi phí mô hình

LiteLLM báo tổng ước tính **0,006252 USD** cho cả quá trình đo. [Môi trường tích hợp đầu](../evidence/cp1-core.txt) ghi 0,00125175 USD, [môi trường kiểm tra mới](../evidence/cp6-observability.txt) ghi 0,00500025 USD. Hai giá trị được lấy từ hai cơ sở dữ liệu độc lập. Không cộng các dòng chi phí tích lũy của từng lượt kiểm tra trên cùng một cơ sở dữ liệu. Embedding chạy tại máy, không phát sinh phí API. Đây là số đo của gateway, số tiền Google thực thu còn tùy gói dịch vụ và hạn mức miễn phí.

## 9. Lỗi gặp trong thực tế

| Hiện tượng | Nguyên nhân và cách khắc phục |
|---|---|
| Không thể kết nối Docker khi bắt đầu | Docker Desktop chưa chạy, ổ C còn ít chỗ trống. Dùng Docker Engine trong WSL riêng trên ổ D. |
| ImportError với ExecutionInfo | Bản langgraph-prebuilt cài gián tiếp không khớp LangGraph. Ghim 1.0.8 cho image ứng dụng và thử import lại. |
| Sandbox không khởi động | UID không đặc quyền thiếu quyền mở Docker socket. Lấy GID từ socket và thêm nhóm phụ cho riêng runner. |
| Prometheus chỉ thu được 9/10 đích | LiteLLM yêu cầu quyền admin tại đường dẫn metrics. Cho phép scrape metrics trên mạng lab, vẫn yêu cầu xác thực ở API mô hình. |
| Grafana báo database is locked | SQLite gặp tranh chấp khi khởi tạo plugin và provisioning. Bật WAL, tăng retry, tắt tự cài plugin. |
| Langfuse dừng vì hết heap | Mức 768 MiB không đủ cho Node. Điều chỉnh heap lên 1.450 MiB và tăng giới hạn container web. |
| Healthcheck xanh nhưng mất trace trên project mới | Máy chủ chỉ nghe trên một địa chỉ nội bộ. Đặt HOSTNAME=0.0.0.0 trong container Langfuse. Cổng máy thật vẫn bind 127.0.0.1. Kiểm tra lại đường gọi từ agent và trace theo sessionId. |

## 10. Giới hạn

Chưa chạy bộ biến thể ẩn của giảng viên. Bộ định tuyến tiếng Việt có thể yêu cầu diễn đạt lại nếu thiếu thông tin hoặc cách nêu số tiền không rõ. CDC giả định một partition cho mỗi topic, pipeline có một tiến trình ghi, việc ghi manifest và PostgreSQL không phải giao dịch phân tán. Docker socket là quyền nhạy cảm. Hệ thống chỉ dùng trong lab. Chưa đo tải dài hạn, chưa thử gVisor hoặc mô hình hội thoại Qwen.

## 11. Đóng góp

Nguyễn Quốc Hưng là thành viên duy nhất, phụ trách hạ tầng, dữ liệu, gateway, agent, quan sát, kiểm thử, tài liệu và demo, có sử dụng Codex hỗ trợ lập trình và kiểm thử. [Lịch sử PR](https://github.com/hung309911/K5-Track2-Day28-NguyenQuocHung-2A202603553-Capstone/pulls?q=is%3Apr+is%3Amerged) tách các phần theo công việc. Không có thành viên thứ hai để review chéo. Đề gốc yêu cầu nhóm 3–6 người nên phần cộng tác cần giảng viên xem xét theo trường hợp cá nhân.

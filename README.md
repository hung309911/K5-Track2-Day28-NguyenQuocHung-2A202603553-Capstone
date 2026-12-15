# Trợ lý dữ liệu nội bộ · Day 28

**Nguyễn Quốc Hưng** · 2A202603553 · [@hung309911](https://github.com/hung309911) · K5 · Track 2

Trợ lý tra cứu khách hàng và đơn hàng của một nhà phân phối thiết bị văn phòng. Mỗi đề xuất nâng hạn mức phải được xác nhận trước khi ghi vào ERP. Tất cả công ty, đơn hàng và quy định trong bài đều là dữ liệu mô phỏng.

[Báo cáo](submission/REPORT.md) · [Kịch bản demo](submission/DEMO.md) · [Bằng chứng](evidence/) · [Grafana](submission/grafana.png) · [Langfuse](submission/langfuse.png) · [Phân công](TEAM.md) · [Đề bài gốc](https://github.com/VinUni-AI20k/GD2-Track2-Day28-Capstone-Lab)

![Tra cứu dữ liệu và duyệt đề xuất trên trình duyệt](submission/tro-ly.png)

## Chạy từ máy trống

Dùng Linux hoặc WSL2, Docker Engine và Compose v2 có Buildx, Python ≥ 3.11, GNU Make, Git, curl. Nên cấp 12 GiB RAM và 6 CPU cho Docker, chuẩn bị 40 GiB trống. Mở terminal trong hệ có quyền chạy Docker. Windows dùng terminal WSL. Chạy từng dòng dưới đây trong cùng một terminal Bash.

```bash
git clone https://github.com/hung309911/K5-Track2-Day28-NguyenQuocHung-2A202603553-Capstone.git
cd K5-Track2-Day28-NguyenQuocHung-2A202603553-Capstone
umask 077
read -rsp 'Khóa Google AI Studio của bạn: ' model_key
printf 'LLM_MODEL=gemini/gemini-3.1-flash-lite\nLLM_API_KEY=%s\n' "$model_key" > .llm.env && unset model_key
make up
make test
make verify
make status
```

- Để đổi nhà cung cấp, dùng tên model có tiền tố LiteLLM trong `.llm.env`, ví dụ `openai/gpt-4o-mini`, và điền khóa của chính nhà cung cấp đó. Chỉ LiteLLM nhận tệp này. Sau khi đổi, chạy `make up`. Chi phí yêu cầu mô hình do chủ khóa chịu.
- `make models` tải trước MiniLM đa ngôn ngữ, xác minh SHA-256 và lưu vào `models/`. `make up` tự làm bước này nếu thiếu, sinh bí mật riêng vào `.env`, tạo dữ liệu ban đầu khi CRM trống, đăng ký CDC, chạy pipeline, kiểm tra các dịch vụ và chờ Prometheus. Giữ nguyên `.env` khi tái sử dụng volume. Để đổi seed trên **volume mới**, chạy `SEED=2027 make up`.
- `make test` chạy 10 tình huống thật, khởi động lại agent và thêm đúng một đề xuất thử nếu ca 4 thành công. Mỗi lần chạy ghi tệp mới vào `evidence/`. `make verify` kiểm tra hạ tầng, quyền, truy vết và tạo log CP1–CP7. Cả hai lệnh có gọi mô hình.
- `make stop` dừng các container và giữ dữ liệu. Dùng `make up` để bật lại. Để chấm trên volume trống mà vẫn giữ dữ liệu cũ, sau khi dừng hãy đặt `export COMPOSE_PROJECT_NAME=vin-day28-check` trong một terminal mới và dùng cùng terminal cho toàn bộ lệnh còn lại.

## Demo một người

Trên máy Windows đã cài riêng Ubuntu WSL tên `VinDay28` với Docker Engine bên trong, có thể nhấp đúp `MO-LAB.cmd` để khởi động và mở trình duyệt. `DUNG-LAB.cmd` dừng lab, giữ volume. Hai tệp này dành riêng cho cấu hình WSL đó. Trên máy khác dùng các lệnh Make ở trên.

1. Mở [trợ lý](http://127.0.0.1:28101/). Chọn `analyst`, nhập giá trị `ANALYST_PASSWORD` trong `.env`. Mật khẩu của `viewer` và `admin` là `VIEWER_PASSWORD` và `ADMIN_PASSWORD`. Không chia sẻ tệp này.
2. Chọn câu rà soát khách hàng và bấm **Gửi**. Đối chiếu doanh thu, phiên bản Gold và nguồn chính sách. Chọn **Xem trace** sau khi Langfuse đã nhận sự kiện.
3. Chọn đề xuất nâng hạn mức, đọc lại mã khách, số tiền và lý do. Chọn **Từ chối** hoặc **Duyệt và gửi vào ERP**. Gửi lại cùng nội dung trong cùng hội thoại để kiểm tra mã phiếu.
4. Đăng nhập lại bằng `viewer` để kiểm tra việc từ chối. Hỏi về đơn ERP rồi hỏi riêng về hạn mức CRM.
5. Để trình diễn CDC qua Airflow, chạy `make demo`. Lệnh giảm tạm 1 triệu VND của một khách mẫu, đợi Gold tăng phiên bản, hỏi trợ lý, chờ quyết định tại terminal rồi khôi phục hạn mức ban đầu. Phiếu gửi thành công vẫn được giữ để đối chiếu.

Tài khoản Grafana và Airflow là `admin`, dùng lần lượt `GRAFANA_PASSWORD` và `AIRFLOW_PASSWORD`. Langfuse dùng `admin@example.org` và `LANGFUSE_PASSWORD`. MinIO dùng `lakeadmin` và `MINIO_ROOT_PASSWORD`. Địa chỉ email chỉ dùng trong lab.

## Dịch vụ

Tất cả cổng máy chủ chỉ lắng nghe tại `127.0.0.1`. Có 22 dịch vụ thường trực và một tác vụ `register-cdc` chạy một lần.

| Cổng | Dịch vụ | Mục đích |
|---|---|---|
| [28101](http://127.0.0.1:28101/docs) | agent-api | Giao diện, JWT, chat, HITL, công cụ |
| [28102](http://127.0.0.1:28102) | airflow | Theo dõi hai DAG |
| 28103 / [28104](http://127.0.0.1:28104) | minio | S3 / console |
| [28105](http://127.0.0.1:28105) | grafana | 16 panel vận hành |
| [28106](http://127.0.0.1:28106/targets) | prometheus | 10 mục tiêu và SLO |
| 28107 | qdrant | Thư mục chính sách, cần API key |
| 28108 | litellm | Gateway cho `llm`, `embed` và `/mcp` |
| [28109](http://127.0.0.1:28109) | langfuse-web | Trace theo hội thoại |
| [28111](http://127.0.0.1:28111/.well-known/agent-card.json) | research-agent | Thẻ A2A, nghiên cứu chỉ đọc |
| 28112 / 28113 / 28114 | mcp-data / mcp-knowledge / mcp-actions | Streamable HTTP, kiểm tra JWT lần hai |
| 28115 | connect | Debezium, trạng thái vin-source |
| 28116 | pipeline | Delta, contract, lineage, công bố |
| Nội bộ | postgres, kafka, scheduler, vllm-embedding, sandbox-runner, redis, clickhouse, langfuse-worker | Không công khai cổng |

## Cách dữ liệu đi qua hệ thống

```mermaid
flowchart LR
  A[CRM và ERP] --> B[Debezium] --> C[Kafka] --> D[Bronze]
  D --> E[Silver] --> F{Contract SQL}
  F -->|Vi phạm| Q[Quarantine]
  F -->|Đạt| G[Gold] --> H[Manifest và serving]
  I[JSON chính sách] --> J[Delta và contract] --> K[LiteLLM embed] --> L[Qdrant]
  U[Người dùng] --> M[Agent và checkpoint] --> N[LiteLLM]
  N --> O[3 MCP]
  O --> A
  O --> H
  O --> L
  M --> P[Sandbox và A2A]
  M --> R[Langfuse]
  M --> S[Prometheus và Grafana]
```

[Xem thiết kế triển khai](docs/IMPLEMENTATION.md) · [Đặc tả API](docs/API-SPEC.md) · [Bộ kiểm thử](tests/ACCEPTANCE.md) · [Tiêu chí chấm](RUBRIC.md)

**An toàn khi vận hành** — Đây là lab cá nhân. Không dùng dữ liệu thật, không công khai cổng. Container sandbox-runner có quyền truy cập socket Docker. Không gắn socket này với môi trường sản xuất. Các bài thử gây gián đoạn và cách khôi phục được ghi trong tài liệu triển khai.

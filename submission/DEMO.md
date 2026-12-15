# Kịch bản trình bày cá nhân

## Chuẩn bị

Chạy `make up`, kiểm tra `make status`. Mở sẵn [trợ lý](http://127.0.0.1:28101), [Airflow](http://127.0.0.1:28102), [Grafana](http://127.0.0.1:28105) và [Langfuse](http://127.0.0.1:28109). Đăng nhập trước khi chia sẻ màn hình. Không trình chiếu tệp môi trường hoặc công cụ quản lý mật khẩu.

## Trình diễn trong khoảng 5 phút

| Thời điểm | Thao tác | Điểm cần chỉ ra |
|---|---|---|
| 0–1 phút | Chạy `make demo`. Chuyển qua Airflow, mở DAG `day28_cdc`. | Một thay đổi ở CRM được phát qua Debezium. Bronze đọc offset mới. Dữ liệu chỉ được công bố khi qua đủ kiểm tra. |
| 1–2 phút | So sánh phiên bản trước và sau trong terminal. Mở trang trợ lý và hỏi về cùng mã khách. | Hạn mức đọc từ CRM, doanh thu đã xác nhận lấy từ Gold. Tổng tiền gồm các đơn confirmed và paid. |
| 2–3 phút | Đọc đề xuất trong terminal và nhập `DUYET` nếu đồng ý ghi phiếu vào bộ dữ liệu thử. | Trước khi xác nhận, hệ thống chỉ có checkpoint. Sau xác nhận mới xuất hiện mã R-… và trạng thái submitted. Hạn mức thực tế không tự tăng. |
| 3–4 phút | Mở trace bằng liên kết vừa in. Xem thời lượng CHAT, các span TOOL, chi phí và session. | Truy vết được lượt hỏi và các công cụ. Demo tự khôi phục giá trị CRM đã chỉnh. |
| 4–5 phút | Đổi sang viewer và hỏi đơn ERP. Mở Grafana rồi xem bằng chứng kiểm tra contract. | Quyền được chặn tại hai lớp. Dashboard cho thấy lượt từ chối và tình trạng các service. |

## Những câu hỏi nên giải thích được

- **Tại sao không trùng doanh thu khi một đơn chuyển từ confirmed sang paid?** Silver chỉ giữ bản mới nhất theo mã đơn. Gold cộng một lần, đồng thời tổng hợp đơn và đề xuất ở hai truy vấn riêng trước khi nối theo khách.
- **Nếu Airflow chạy lại sau khi mất kết nối thì sao?** Offset đã ghi trong Delta là điểm tiếp tục. Bản chưa công bố sẽ được kiểm tra lại. Mã idempotency và ràng buộc UNIQUE bảo vệ thao tác ghi vào ERP.
- **Vì sao không lọc vai trò sau khi lấy tài liệu?** Điều kiện min_role được đưa vào Qdrant để tài liệu vượt quyền không đi vào ngữ cảnh mô hình.
- **Khi nào Gold cũ vẫn đúng?** Nếu nguồn không thay đổi, phiên bản được giữ nguyên. Nếu dữ liệu vi phạm, hệ thống giữ bản cuối đạt chuẩn và ghi báo cáo cách ly. Kiểm tra nhịp Bronze để phân biệt với pipeline bị dừng.
- **Ai duyệt trong nhóm một người?** Analyst xem lại và quyết định trong một yêu cầu riêng. Viewer không có quyền duyệt. Bài chưa có kiểm duyệt độc lập giữa hai thành viên.

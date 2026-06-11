# Distributed Dispute Management System

Hệ thống mô phỏng quy trình xử lý khiếu nại/đổi trả theo kiến trúc phân tán. Dự án gồm một API trung tâm, hai worker chuyên trách, lớp dữ liệu mẫu trên Elasticsearch, hàng đợi RabbitMQ, và giao diện Streamlit để người dùng gửi ca khiếu nại và theo dõi kết quả.

Khi demo, nên chạy toàn bộ trên 1 máy để ổn định: RabbitMQ và Elasticsearch chạy bằng Docker, còn `master.py`, `worker_order.py`, `worker_policy.py` và `app.py` chạy ở các terminal riêng.

## Kiến trúc

- `master.py`: FastAPI gateway nhận yêu cầu, phát message vào RabbitMQ, gom phản hồi từ các worker, rồi gọi Gemini để đưa ra phán quyết cuối cùng.
- `worker_order.py`: Worker tra cứu thông tin đơn hàng từ Elasticsearch.
- `worker_policy.py`: Worker tra cứu chính sách đổi trả trực tiếp từ Elasticsearch, ưu tiên dò theo category rồi match nội dung chính sách.
- `setup_db.py`: Tạo index và nạp dữ liệu mẫu vào Elasticsearch.
- `app.py`: Giao diện Streamlit cho customer/admin.
- `config.py`: Cấu hình RabbitMQ dùng chung, bao gồm exchange, queue và dead-letter queue.

## Yêu cầu

- Python 3.10+.
- RabbitMQ đang chạy cục bộ hoặc có thể truy cập từ máy bạn.
- Elasticsearch đang chạy, mặc định tại `http://localhost:9200`.
- Một API key cho Gemini qua `GEMINI_API_KEY` hoặc `GOOGLE_API_KEY`.

## Cài đặt

Tạo môi trường ảo và cài dependency cần thiết:

```bash
python -m venv .venv
.venv\Scripts\activate
pip install fastapi uvicorn streamlit requests pika elasticsearch google-genai llama-index llama-index-vector-stores-elasticsearch
```

Nếu dự án của bạn đã có file requirements riêng, có thể dùng `pip install -r requirements.txt` thay cho lệnh trên.

## Biến môi trường

Thiết lập các biến sau nếu cần đổi giá trị mặc định:

- `GEMINI_API_KEY` hoặc `GOOGLE_API_KEY`
- `RABBITMQ_HOST` mặc định là `localhost`
- `ELASTICSEARCH_HOST` mặc định là `http://localhost:9200`

Ví dụ trên PowerShell:

```powershell
$env:GEMINI_API_KEY="your-api-key"
$env:RABBITMQ_HOST="localhost"
$env:ELASTICSEARCH_HOST="http://localhost:9200"
```

## Khởi tạo dữ liệu

Chạy script khởi tạo Elasticsearch trước khi chạy worker hoặc API:

```bash
python setup_db.py
```

Script này sẽ xóa và tạo lại 2 index:

- `orders_metadata`
- `return_policies`

## Chạy hệ thống

Khuyến nghị demo: chạy trên 1 máy với nhiều terminal riêng.

Chuẩn bị trước:
- Docker đang chạy RabbitMQ và Elasticsearch.
- Mở 4 terminal cho `worker_order.py`, `worker_policy.py`, `master.py` và `app.py`.

Mở các tiến trình theo thứ tự sau:

1. Chạy worker đơn hàng:

```bash
python worker_order.py
```

2. Chạy worker chính sách:

```bash
python worker_policy.py
```

3. Chạy API trung tâm:

```bash
uvicorn master:app --reload --host 127.0.0.1 --port 8000
```

4. Chạy giao diện Streamlit:

```bash
streamlit run app.py
```

Nếu muốn kiểm tra hệ thống nhanh, mở thêm:
- `http://127.0.0.1:8000/docs` để xem API.
- `http://localhost:15672` để xem RabbitMQ Management.

## Luồng xử lý

1. Người dùng nhập mã đơn hàng và lý do khiếu nại trên Streamlit.
2. `app.py` gửi request tới `master.py`.
3. Master phát message vào RabbitMQ fanout exchange.
4. `worker_order.py` và `worker_policy.py` xử lý song song.
5. Master gom phản hồi, gọi Gemini để tổng hợp phán quyết, rồi trả kết quả về frontend.
6. Nếu worker lỗi hoặc timeout, message có thể được đẩy vào dead-letter queue để kiểm tra sau.

## Các endpoint chính

- `POST /api/dispute`: nhận ca khiếu nại và trả kết quả xử lý.
- `GET /api/dlq`: xem message trong dead-letter queue cho admin.
- `GET /health`: kiểm tra trạng thái Elasticsearch, RabbitMQ, worker và DLQ.

## Gợi ý kiểm tra nhanh

- `http://127.0.0.1:8000/docs` để xem Swagger UI của FastAPI.
- `http://localhost:15672` để xem RabbitMQ Management nếu bạn đã bật plugin quản trị.
- `http://localhost:9200` để kiểm tra Elasticsearch.

## Ghi chú

- Dữ liệu mẫu trong `setup_db.py` có các mã đơn `ORD001` đến `ORD006`.
- `worker_policy.py` hiện dùng truy vấn Elasticsearch trực tiếp để ổn định khi demo, tránh phụ thuộc vào embedding model.
- Mốc thời gian giả lập dùng chung được khai báo trong `config.py` để tránh lệch dữ liệu giữa các module.
- Nếu bạn đổi host/port mặc định, hãy cập nhật biến môi trường tương ứng trước khi chạy các tiến trình.
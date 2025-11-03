# Wiki Dự án Data-System

## 1. Tổng quan

Dự án này là một quy trình dữ liệu đầu cuối được thiết kế để thu thập các câu lệnh xAPI từ LRS SCORM Cloud, xử lý chúng và lưu trữ vào hồ dữ liệu (MinIO) và kho dữ liệu (SQL Server). Hệ thống tận dụng Apache Kafka để xếp hàng tin nhắn và Apache Spark để xử lý và sắp xếp dữ liệu, được điều phối bởi Apache Airflow. Một ứng dụng FastAPI đóng vai trò là giao diện chính để kích hoạt các quy trình nhập và tải dữ liệu.

## 2. Kiến trúc

Kiến trúc của dự án bao gồm một số thành phần chính, chủ yếu được quản lý bởi Docker Compose để dễ dàng triển khai và mở rộng:

-   **Thu thập dữ liệu (Data Ingestion)**: Thu thập các câu lệnh xAPI từ API LRS SCORM Cloud.
-   **Hàng đợi tin nhắn (Message Queuing)**: Apache Kafka được sử dụng để truyền tải dữ liệu đã thu thập.
-   **Hồ dữ liệu (Data Lake)**: MinIO đóng vai trò là hồ dữ liệu, lưu trữ dữ liệu thô và bán xử lý.
-   **Xử lý dữ liệu (Data Processing)**: Apache Spark được sử dụng để sắp xếp và chuyển đổi dữ liệu trước khi tải.
-   **Kho dữ liệu (Data Warehouse)**: SQL Server được sử dụng làm kho dữ liệu cho dữ liệu có cấu trúc và phân tích.
-   **Điều phối (Orchestration)**: Apache Airflow quản lý và lên lịch các quy trình luồng dữ liệu (DAGs).
-   **Giao diện API (API Interface)**: Một ứng dụng FastAPI cung cấp các điểm cuối để kích hoạt các hoạt động dữ liệu khác nhau.

## 3. Các dịch vụ và chức năng

### 3.1. Ứng dụng FastAPI (`main.py`)

Tệp `main.py` hiển thị ba điểm cuối API chính:

-   `/ingest_log_xAPI`: Kích hoạt quá trình nhập dữ liệu, tìm nạp các câu lệnh xAPI từ SCORM Cloud và xuất bản chúng lên Kafka.
-   `/load_to_datalake`: Tiêu thụ dữ liệu từ Kafka, xử lý và tải vào MinIO (hồ dữ liệu).
-   `/load_to_datawarehouse`: Trích xuất dữ liệu từ MinIO, chuyển đổi và tải vào SQL Server (kho dữ liệu).

### 3.2. Các dịch vụ cốt lõi (thư mục `services/`)

-   **`IngestData.py`**:
    -   Kết nối với API LRS SCORM Cloud bằng cách sử dụng các biến môi trường (`API_ENDPOINT_SCORM`, `API_KEY_SCORM`, `API_SECRET_SCORM`).
    -   Tìm nạp các câu lệnh xAPI và xuất bản mỗi câu lệnh vào một topic Kafka (ví dụ: `demo_java`).
-   **`LoadDataLake.py`**:
    -   Tiêu thụ tin nhắn từ một topic Kafka.
    -   Sử dụng Spark (thông qua `ArrangeData.py`) để sắp xếp các câu lệnh xAPI theo dấu thời gian.
    -   Lưu trữ dữ liệu đã sắp xếp dưới dạng tệp JSON trong các bucket MinIO, được phân loại theo ngày và giờ (ví dụ: `yyyy/MM/dd/HH:mm:ss_log_xAPI.json`).
-   **`LoadDatawarehouse.py`**:
    -   Thực hiện quy trình ETL (Extract, Transform, Load).
    -   **Extract**: Truy xuất các đối tượng JSON (câu lệnh xAPI) từ MinIO cho một ngày cụ thể.
    -   **Load**: Kết nối với SQL Server và chèn dữ liệu xAPI đã trích xuất vào các bảng chiều (`dim_actor_account`, `dim_verb`, `activity_detail`, `dim_context`) và bảng sự kiện (`fact_statement`), cũng như bảng cầu nối (`bridge_context_activity`).
-   **`ArrangeData.py`**:
    -   Xử lý các bản ghi Kafka thô.
    -   Sử dụng Apache Spark để tạo DataFrame, chuyển đổi dấu thời gian và sắp xếp các câu lệnh xAPI.
    -   Trả về các câu lệnh đã sắp xếp dưới dạng danh sách các đối tượng JSON.

### 3.3. Các mô-đun tiện ích

-   **`kafka_utils/kafka.py`**: Cung cấp các hàm trợ giúp để tạo các thể hiện `KafkaProducer` và `KafkaConsumer` của Kafka.
-   **`minio_utils/minio.py`**: Đóng gói các chức năng client của MinIO, bao gồm kiểm tra sự tồn tại của bucket, tạo bucket, đưa đối tượng, lấy đối tượng và liệt kê tên đối tượng.
-   **`msqlserver_utils/msqlserver.py`**: Xử lý các kết nối cơ sở dữ liệu SQL Server bằng cách sử dụng `pyodbc` và cung cấp các phương thức để chèn dữ liệu xAPI vào các bảng kho dữ liệu.
-   **`spark_utils/spark.py`**: Quản lý việc tạo và vòng đời của `SparkSession` để xử lý dữ liệu phân tán.

## 4. Thiết lập Docker Compose (thư mục `docker-compose/`)

Dự án sử dụng Docker Compose để quản lý các dịch vụ khác nhau:

-   **`airflow/docker-compose.yaml`**:
    -   Thiết lập môi trường Apache Airflow với `PostgreSQL` làm cơ sở dữ liệu siêu dữ liệu và `Redis` làm broker Celery.
    -   Bao gồm các dịch vụ cho máy chủ API Airflow, bộ lập lịch, bộ xử lý DAG, worker, triggerer và dịch vụ khởi tạo.
    -   Hiển thị giao diện người dùng Airflow trên cổng `8082`.
    -   Mount các thư mục `dags`, `logs`, `config`, `plugins` và `src` cục bộ vào các container Airflow.
-   **`datalake/docker-compose.yml`**:
    -   Triển khai máy chủ MinIO, được cấu hình làm hồ dữ liệu của dự án.
    -   Hiển thị API MinIO trên cổng `9000` và giao diện điều khiển trên cổng `9001`.
    -   Sử dụng `./data/minio` để lưu trữ dữ liệu vĩnh viễn.
-   **`datawarehouse/docker-compose.yml`**:
    -   Thiết lập một phiên bản Microsoft SQL Server.
    -   Hiển thị SQL Server trên cổng `1433`.
    -   Sử dụng một Docker volume (`msql_data`) để duy trì cơ sở dữ liệu.
-   **`kalfka/docker-compose.yml`**:
    -   Triển khai một broker Apache Kafka.
    -   Hiển thị Kafka trên các cổng `9092` (nội bộ) và `29092` (bên ngoài, cho các client cục bộ).
    -   Bao gồm `kafka-ui` để giám sát và quản lý các topic Kafka, có thể truy cập trên cổng `8081`.

## 5. Thiết lập và chạy hệ thống

1.  **Khởi tạo Airflow (chỉ thiết lập lần đầu)**:
    ```bash
    docker-compose -f docker-compose/airflow/docker-compose.yaml up airflow-init
    ```
2.  **Khởi động tất cả các dịch vụ khác**:
    ```bash
    docker-compose -f docker-compose/datalake/docker-compose.yml up -d
    docker-compose -f docker-compose/datawarehouse/docker-compose.yml up -d
    docker-compose -f docker-compose/kalfka/docker-compose.yml up -d
    docker-compose -f docker-compose/airflow/docker-compose.yaml up -d # Khởi động Airflow sau khi init
    ```
    *Lưu ý: Lệnh `docker-compose up -d` từ `README.md` dường như ngụ ý một tệp compose duy nhất trong thư mục gốc, nhưng dựa trên cấu trúc dự án, các tệp `docker-compose.yml` riêng biệt tồn tại trong các thư mục con. Các lệnh trên phản ánh cấu trúc này.*

3.  **Chạy ứng dụng FastAPI**:
    ```bash
    fastapi dev main.py --port 5000
    ```

## 6. Điểm truy cập

-   **Giao diện người dùng Airflow**: `localhost:8082` (tên người dùng: `airflow`, mật khẩu: `airflow`)
-   **Giao diện người dùng Kafka**: `localhost:8081`
-   **Bảng điều khiển MinIO**: `localhost:9001` (tên người dùng: `thuanbuidepchai`, mật khẩu: `vodichtoanvutru`)
-   **FastAPI**: `localhost:5000`

## 7. Cấu hình

Thông tin nhạy cảm và chi tiết kết nối được quản lý thông qua các biến môi trường, thường được tải từ tệp `.env` (thông qua `python-dotenv`). Các biến chính bao gồm:

-   `API_ENDPOINT_SCORM`, `API_KEY_SCORM`, `API_SECRET_SCORM` cho API SCORM Cloud.
-   `BOOTSTRAPSERVERS` cho kết nối Kafka.
-   `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY` cho MinIO.
-   `MSQL_SERVER`, `MSQL_DATABASE`, `MSQL_USERNAME`, `MSQL_PASSWORD`, `MSQL_DRIVER` cho SQL Server.

## 8. Cải tiến tiềm năng / Công việc trong tương lai

-   **Xử lý lỗi và ghi nhật ký**: Nâng cao khả năng xử lý lỗi và ghi nhật ký trên tất cả các dịch vụ để giám sát và gỡ lỗi tốt hơn.
-   **Xác thực dữ liệu**: Triển khai xác thực dữ liệu mạnh mẽ hơn cho các câu lệnh xAPI đã nhập.
-   **Khả năng mở rộng**: Khám phá các tùy chọn để mở rộng các thành phần Kafka, Spark và SQL Server cho khối lượng dữ liệu lớn hơn.
-   **Bảo mật**: Triển khai các biện pháp bảo mật mạnh mẽ hơn cho khóa API, thông tin đăng nhập cơ sở dữ liệu và giao tiếp giữa các dịch vụ.
-   **Airflow DAGs**: Phát triển các DAG Airflow toàn diện để điều phối toàn bộ quy trình dữ liệu, bao gồm nhập dữ liệu, tải vào hồ dữ liệu và ETL kho dữ liệu.
-   **Lược đồ SQL Server**: Xem xét và tối ưu hóa lược đồ SQL Server để đạt hiệu suất và đáp ứng các yêu cầu phân tích cụ thể.
-   **Giải quyết xung đột**: Giải quyết xung đột hợp nhất trong `msqlserver_utils/msqlserver.py`.

---
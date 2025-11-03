## 1. Tổng quan (Overview)

Dự án này là một quy trình dữ liệu end-to-end được thiết kế để thu thập các **xAPI statements** từ **LRS SCORM Cloud**, xử lý chúng và lưu trữ vào một **Data Lake** (**MinIO**) và một **Data Warehouse** (**SQL Server**). Hệ thống tận dụng **Apache Kafka** cho hàng đợi tin nhắn và **Apache Spark** để xử lý và sắp xếp dữ liệu, được điều phối bởi **Apache Airflow**. Một ứng dụng **FastAPI** đóng vai trò là giao diện chính để kích hoạt các quy trình **data ingestion** và **loading**.

## 2. Kiến trúc (Architecture)

Kiến trúc của dự án bao gồm một số thành phần chính, chủ yếu được quản lý bởi **Docker Compose** để dễ dàng triển khai và mở rộng:

-   **Data Ingestion**: Thu thập các **xAPI statements** từ **LRS SCORM Cloud API**.
-   **Message Queuing**: **Apache Kafka** được sử dụng để stream dữ liệu đã **ingested**.
-   **Data Lake**: **MinIO** đóng vai trò là **Data Lake**, lưu trữ dữ liệu thô và bán xử lý.
-   **Data Processing**: **Apache Spark** được sử dụng để sắp xếp và chuyển đổi dữ liệu trước khi **loading**.
-   **Data Warehouse**: **SQL Server** được sử dụng làm **Data Warehouse** cho dữ liệu có cấu trúc và phân tích.
-   **Orchestration**: **Apache Airflow** quản lý và lên lịch các **data pipeline workflows** (**DAGs**).
-   **API Interface**: Một ứng dụng **FastAPI** cung cấp các **endpoints** để kích hoạt các hoạt động dữ liệu khác nhau.

## 3. Các dịch vụ và chức năng (Services and Functionalities)

### 3.1. Ứng dụng FastAPI (`main.py`)

Tệp `main.py` hiển thị ba **API endpoints** chính:

-   `/ingest_log_xAPI`: Kích hoạt quá trình **data ingestion**, tìm nạp các **xAPI statements** từ **SCORM Cloud** và publish chúng lên **Kafka**.
-   `/load_to_datalake`: Consume dữ liệu từ **Kafka**, xử lý và **load** vào **MinIO** (**Data Lake**).
-   `/load_to_datawarehouse`: Extract dữ liệu từ **MinIO**, **transform** và **load** vào **SQL Server** (**Data Warehouse**).

### 3.2. Core Services (thư mục `services/`)

-   **`IngestData.py`**:
    -   Kết nối với **LRS SCORM Cloud API** bằng cách sử dụng các **environment variables** (`API_ENDPOINT_SCORM`, `API_KEY_SCORM`, `API_SECRET_SCORM`).
    -   Tìm nạp các **xAPI statements** và **publish** mỗi **statement** vào một **Kafka topic** (ví dụ: `demo_java`).
-   **`LoadDataLake.py`**:
    -   Consume **messages** từ một **Kafka topic**.
    -   Sử dụng **Spark** (thông qua `ArrangeData.py`) để sắp xếp các **xAPI statements** theo **timestamp**.
    -   Lưu trữ dữ liệu đã sắp xếp dưới dạng các tệp **JSON** trong các **MinIO buckets**, được phân loại theo ngày và giờ (ví dụ: `yyyy/MM/dd/HH:mm:ss_log_xAPI.json`).
-   **`LoadDatawarehouse.py`**:
    -   Thực hiện quy trình **ETL** (**Extract**, **Transform**, **Load**).
    -   **Extract**: Truy xuất các đối tượng **JSON** (**xAPI statements**) từ **MinIO** cho một ngày cụ thể.
    -   **Load**: Kết nối với **SQL Server** và insert dữ liệu **xAPI** đã **extracted** vào các **dimension tables** (`dim_actor_account`, `dim_verb`, `activity_detail`, `dim_context`) và một **fact table** (`fact_statement`), cũng như một **bridge table** (`bridge_context_activity`).
-   **`ArrangeData.py`**:
    -   Xử lý các **Kafka records** thô.
    -   Sử dụng **Apache Spark** để tạo một **DataFrame**, **cast timestamps** và sắp xếp các **xAPI statements**.
    -   Trả về các **statements** đã sắp xếp dưới dạng danh sách các đối tượng **JSON**.

### 3.3. Utility Modules (Mô-đun tiện ích)

-   **`kafka_utils/kafka.py`**: Cung cấp các hàm trợ giúp để tạo các **KafkaProducer** và **KafkaConsumer** instances.
-   **`minio_utils/minio.py`**: Đóng gói các chức năng **MinIO client**, bao gồm kiểm tra sự tồn tại của **bucket**, tạo **buckets**, **put objects**, **get objects** và liệt kê **object names**.
-   **`msqlserver_utils/msqlserver.py`**: Xử lý các kết nối **SQL Server database** bằng cách sử dụng `pyodbc` và cung cấp các phương thức để **insert xAPI data** vào các **data warehouse tables**.
-   **`spark_utils/spark.py`**: Quản lý việc tạo và vòng đời của **SparkSession** để xử lý dữ liệu phân tán.

## 4. Triển khai các thành phần chính (Key Component Implementations)

### 4.1. Apache Kafka

-   **Vai trò**: **Kafka** được sử dụng như một **message broker** để xử lý dòng dữ liệu **xAPI statements** từ **SCORM Cloud** trước khi chúng được lưu trữ vào **Data Lake**. Điều này cho phép hệ thống xử lý dữ liệu theo thời gian thực hoặc gần thời gian thực và cung cấp khả năng chịu lỗi.
-   **Topic**: Dữ liệu được gửi đến **Kafka topic** `demo_java`.
-   **Producer**: Trong `services/IngestData.py`, một **KafkaProducer** được tạo bằng `kafkautils.create_producer` để gửi các **xAPI statements** dưới dạng **bytes** đã mã hóa `utf-8`.
-   **Consumer**: Trong `services/LoadDataLake.py`, một **KafkaConsumer** được tạo bằng `kafkautils.create_consumer` để đọc dữ liệu từ **topic** `demo_java`.
-   **Docker Compose**: Cấu hình **Docker Compose** (`docker-compose/kalfka/docker-compose.yml`) triển khai một **Kafka broker** và một **Kafka UI** để giám sát.

### 4.2. Apache Spark

-   **Vai trò**: **Spark** được sử dụng để xử lý và sắp xếp các **xAPI statements** từ **Kafka** trước khi lưu vào **MinIO**. Điều này là quan trọng để đảm bảo tính nhất quán và thứ tự của dữ liệu dựa trên **timestamp**.
-   **Thực hiện**: Trong `services/ArrangeData.py`, hàm `order_xAPI_data_from_kafka` sử dụng **SparkSession** để:
    1.  Tạo **DataFrame** từ các **Kafka records** thô.
    2.  Chuyển đổi trường `time_stamp` (được trích xuất từ **xAPI statement**) thành kiểu **timestamp** chuẩn của **Spark**.
    3.  Sắp xếp **DataFrame** theo **timestamp** đã chuyển đổi (`time_parsed`).
    4.  Thu thập các hàng đã sắp xếp và chuyển đổi chúng trở lại thành danh sách các đối tượng **JSON** đã sắp xếp.
-   **`spark_utils/spark.py`**: Cung cấp **SparkSession** với cấu hình **local mode**.

### 4.3. Cấu trúc MinIO (Data Lake)

-   **Vai trò**: **MinIO** đóng vai trò là **Data Lake**, nơi lưu trữ dữ liệu **xAPI** thô và đã qua xử lý sơ bộ (đã sắp xếp) một cách hiệu quả và có thể mở rộng.
-   **Bucket**: Dữ liệu được lưu trữ trong **bucket** có tên `logsystem`.
-   **Cấu trúc thư mục/tên file**: Các đối tượng (file) trong **MinIO** được tổ chức theo cấu trúc dựa trên ngày và giờ để dễ dàng truy xuất và phân vùng. Ví dụ: `2025/10/24/20:26:44_log_xAPI.json`.
    -   `yyyy/MM/dd`: Cấu trúc thư mục theo năm/tháng/ngày.
    -   `HH:mm:ss_log_xAPI.json`: Tên file bao gồm thời gian và định dạng **JSON**.
-   **Thực hiện**: Module `minio_utils/minio.py` cung cấp các phương thức để kiểm tra, tạo **bucket** và quản lý các **objects** (ví dụ: `put_object`, `get_object`, `get_objects_name`).

### 4.4. Cấu trúc SQL Server (Data Warehouse)

-   **Vai trò**: **SQL Server** được sử dụng làm **Data Warehouse** để lưu trữ dữ liệu **xAPI** đã được **transformed** và cấu trúc, phục vụ cho các mục đích phân tích và báo cáo.
-   **Cấu trúc bảng**: Cơ sở dữ liệu tuân theo mô hình **dimensional modeling** với các **dimension tables**, **fact table** và **bridge table**. Dựa trên `create_db.sql` và `msqlserver_utils/msqlserver.py`, các bảng chính bao gồm:
    -   **Dimension Tables**:
        -   `dim_actor_account`: Chứa thông tin về người thực hiện hành động (**actor**) trong **xAPI statements** (tên tài khoản, trang chủ, tên **actor**, loại đối tượng).
        -   `dim_verb`: Lưu trữ các động từ (**verb**) của hành động (**verb_id**, **verb_display**).
        -   `activity_detail`: Cung cấp thông tin chi tiết về hoạt động (**activity_id**, **definition_name**, **definition_type**, **objectType**).
        -   `dim_context`: Chứa thông tin ngữ cảnh (**context**) của **xAPI statement** (đăng ký, ngôn ngữ, nền tảng, phiên bản **Moodle**, repo plugin, tên sự kiện, chức năng sự kiện).
    -   **Fact Table**:
        -   `fact_statement`: Bảng sự kiện chính, liên kết các **dimension tables** và chứa các số liệu đo lường về **xAPI statement** (ID statement, ID **actor**, ID **verb**, ID đối tượng, ID ngữ cảnh, **timestamp**, **stored**, phiên bản, thông tin **authority**).
    -   **Bridge Table**:
        -   `bridge_context_activity`: Kết nối `dim_context` với `activity_detail` để xử lý các quan hệ phức tạp giữa ngữ cảnh và hoạt động (ví dụ: các hoạt động con trong một ngữ cảnh).
-   **Thực hiện**: Module `msqlserver_utils/msqlserver.py` chịu trách nhiệm **insert data** vào các bảng này, bao gồm cả việc kiểm tra sự tồn tại của bản ghi để tránh trùng lặp và xử lý các cấu trúc **JSON** lồng nhau.

## 5. Thiết lập và chạy hệ thống (Setup and Running the System)

1.  **Initialize Airflow (chỉ thiết lập lần đầu)**:
    ```bash
    docker-compose -f docker-compose/airflow/docker-compose.yaml up airflow-init
    ```
2.  **Start all other services**:
    ```bash
    docker-compose -f docker-compose/datalake/docker-compose.yml up -d
    docker-compose -f docker-compose/datawarehouse/docker-compose.yml up -d
    docker-compose -f docker-compose/kalfka/docker-compose.yml up -d
    docker-compose -f docker-compose/airflow/docker-compose.yaml up -d # Start Airflow after init
    ```
    *Lưu ý: Lệnh `docker-compose up -d` từ `README.md` dường như ngụ ý một tệp **compose file** duy nhất trong thư mục gốc, nhưng dựa trên cấu trúc dự án, các tệp `docker-compose.yml` riêng biệt tồn tại trong các thư mục con. Các lệnh trên phản ánh cấu trúc này.*

3.  **Run FastAPI application**:
    ```bash
    fastapi dev main.py --port 5000
    ```

## 6. Điểm truy cập (Access Points)

-   **Airflow UI**: `localhost:8082` (username: `airflow`, password: `airflow`)
-   **Kafka UI**: `localhost:8081`
-   **MinIO Console**: `localhost:9001` (username: `thuanbuidepchai`, password: `vodichtoanvutru`)
-   **FastAPI**: `localhost:5000`

## 7. Cấu hình (Configuration)

Thông tin nhạy cảm và chi tiết kết nối được quản lý thông qua các **environment variables**, thường được tải từ tệp `.env` (thông qua `python-dotenv`). Các biến chính bao gồm:

-   `API_ENDPOINT_SCORM`, `API_KEY_SCORM`, `API_SECRET_SCORM` cho **SCORM Cloud API**.
-   `BOOTSTRAPSERVERS` cho kết nối **Kafka**.
-   `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY` cho **MinIO**.
-   `MSQL_SERVER`, `MSQL_DATABASE`, `MSQL_USERNAME`, `MSQL_PASSWORD`, `MSQL_DRIVER` cho **SQL Server**.

## 8. Cải tiến tiềm năng / Công việc trong tương lai (Potential Improvements / Future Work)

-   **Error Handling and Logging**: Nâng cao khả năng **error handling** và **logging** trên tất cả các **services** để giám sát và gỡ lỗi tốt hơn.
-   **Data Validation**: Triển khai **data validation** mạnh mẽ hơn cho các **xAPI statements** đã **ingested**.
-   **Scalability**: Khám phá các tùy chọn để **scaling** các thành phần **Kafka**, **Spark** và **SQL Server** cho khối lượng dữ liệu lớn hơn.
-   **Security**: Triển khai các biện pháp **security** mạnh mẽ hơn cho **API keys**, **database credentials** và **inter-service communication**.
-   **Airflow DAGs**: Phát triển các **Airflow DAGs** toàn diện để điều phối toàn bộ **data pipeline**, bao gồm **ingestion**, **data lake loading** và **data warehouse ETL**.
-   **SQL Server Schema**: Xem xét và tối ưu hóa **SQL Server schema** để đạt hiệu suất và đáp ứng các yêu cầu phân tích cụ thể.
-   **Conflict Resolution**: Giải quyết **merge conflict** trong `msqlserver_utils/msqlserver.py`.

---
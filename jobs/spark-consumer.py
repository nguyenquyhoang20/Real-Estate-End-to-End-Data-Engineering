import logging

from cassandra.cluster import Cluster
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, ArrayType


def create_keyspace(session):
    """
    Tạo keyspace (tương tự như database) trong Cassandra
    Keyspace là namespace chứa các tables
    """
    session.execute("""
        CREATE KEYSPACE IF NOT EXISTS property_streams
        WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'};
    """)
    # SimpleStrategy: chiến lược replication đơn giản cho single datacenter
    # replication_factor = 1: chỉ lưu 1 bản copy (không backup)
    print("Keyspace created successfully!")


def create_table(session):
    """
    Tạo table để lưu trữ thông tin bất động sản
    """
    session.execute("""
        CREATE TABLE IF NOT EXISTS property_streams.properties (
            price text,                    -- Giá bán/thuê
            title text,                    -- Tiêu đề listing
            link text,                     -- URL của property listing
            pictures list<text>,           -- Danh sách URL hình ảnh (Cassandra list type)
            floor_plan text,               -- URL hình sơ đồ mặt bằng
            address text,                  -- Địa chỉ đầy đủ
            bedrooms text,                 -- Số phòng ngủ
            bathrooms text,                -- Số phòng tắm
            receptions text,               -- Số phòng khách/tiếp khách
            epc_rating text,               -- Energy Performance Certificate rating
            tenure text,                   -- Loại quyền sở hữu (freehold/leasehold)
            time_remaning_on_lease text,   -- Thời gian còn lại của hợp đồng thuê
            service_charge text,           -- Phí dịch vụ hàng năm
            council_tax_band text,         -- Band thuế hội đồng địa phương
            ground_rent text,              -- Tiền thuê đất hàng năm
            PRIMARY KEY (link)             -- Dùng link làm khóa chính (unique)
        );
    """)

    print("Table created successfully!")


def insert_data(session, **kwargs):
    """
    Insert một record property vào Cassandra

    Args:
        session: Cassandra session object
        **kwargs: Dictionary chứa data của property
    """
    print("Inserting data...")

    # Sử dụng prepared statement với placeholders (%s) để tránh SQL injection
    # kwargs.values() trả về values theo thứ tự của dictionary
    session.execute("""
        INSERT INTO property_streams.properties(price, title , link,pictures,floor_plan ,
            address ,bedrooms ,bathrooms ,receptions ,epc_rating ,tenure ,time_remaning_on_lease ,service_charge ,
            council_tax_band ,ground_rent)
            VALUES (%s, %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    """, kwargs.values())

    print("Data inserted successfully!")


def create_cassandra_session():
    """
    Tạo kết nối đến Cassandra cluster

    Returns:
        session: Cassandra session để thực hiện queries
    """
    # Kết nối đến Cassandra (hostname "cassandra" trong Docker network)
    session = Cluster(["cassandra"]).connect()

    if session is not None:
        # Setup database schema nếu chưa tồn tại
        create_keyspace(session)
        create_table(session)

    return session


def main():
    """
    Hàm main - thiết lập Spark Structured Streaming pipeline
    Pipeline: Kafka → Spark → Cassandra
    """
    # Enable logging để debug
    logging.basicConfig(level=logging.INFO)

    # Khởi tạo Spark Session với các configuration cần thiết
    spark = (SparkSession.builder.appName("RealEstateConsumer")
             # Config kết nối Cassandra
             .config("spark.cassandra.connection.host", "cassandra")
             # Import các dependencies từ Maven Central
             # spark-cassandra-connector: để write vào Cassandra
             # spark-sql-kafka: để read từ Kafka
             .config("spark.jar.packages", "com.datastax.spark:spark-cassandra-connector_2.13:3.4.1,"
                                           "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1")
             .getOrCreate()
             )

    # Tạo streaming DataFrame để đọc từ Kafka
    kafka_df = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", "kafka-broker:29092")  # Kafka server address
                .option("subscribe", "properties")  # Kafka topic name
                .option("startingOffsets", "earliest")  # Đọc từ message cũ nhất
                .load())

    # Định nghĩa schema structure cho JSON data từ Kafka
    # Schema phải match chính xác với JSON structure được gửi từ scraper
    schema = StructType([
        StructField("price", StringType(), True),  # True = cho phép null
        StructField("title", StringType(), True),
        StructField("link", StringType(), True),
        StructField("pictures", ArrayType(StringType()), True),  # Array of strings
        StructField("floor_plan", StringType(), True),
        StructField("address", StringType(), True),
        StructField("bedrooms", StringType(), True),
        StructField("bathrooms", StringType(), True),
        StructField("receptions", StringType(), True),
        StructField("EPC Rating", StringType(), True),  # ⚠️ Tên field khác với Cassandra table
        StructField("tenure", StringType(), True),
        StructField("time_remaining_on_lease", StringType(), True),
        StructField("service_charge", StringType(), True),
        StructField("council_tax_band", StringType(), True),
        StructField("ground_rent", StringType(), True)
    ])

    # Transform data pipeline:
    kafka_df = (kafka_df.selectExpr("CAST(value AS STRING) as value")  # 1. Convert binary → string
                .select(from_json(col("value"), schema).alias("data"))  # 2. Parse JSON → struct
                .select("data.*")  # 3. Flatten struct → columns
                )

    # Setup streaming query để process data
    # foreachBatch: xử lý theo micro-batches thay vì từng record
    # lambda function: với mỗi batch, loop qua từng row và insert vào Cassandra
    cassandra_query = (kafka_df.writeStream
                       .foreachBatch(lambda batch_df, batch_id: batch_df.foreach(
        # ⚠️ PERFORMANCE ISSUE: Tạo session mới cho mỗi row
        lambda row: insert_data(create_cassandra_session(), **row.asDict())
    ))
                       .start()  # Bắt đầu streaming process
                       .awaitTermination()  # Chờ cho đến khi stream dừng
                       )


if __name__ == "__main__":
    main()
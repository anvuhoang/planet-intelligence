FROM apache/airflow:2.10.5-python3.11

# Java cần cho PySpark
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow
# Ghim cùng phiên bản apache-airflow để pip không nâng/hạ cấp Airflow
RUN pip install --no-cache-dir "apache-airflow==2.10.5" \
    "pyspark==3.5.3" "pydantic-settings>=2.2" "requests>=2.31" "pytest>=8" "ruff>=0.6" "jupyterlab>=4"

RUN pip install --no-cache-dir "h3>=4.1,<5"

# Cài dbt-duckdb trong venv riêng để tránh xung đột dependency với apache-airflow
RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-duckdb>=1.8,<1.10" \
    && ln -s /home/airflow/dbt-venv/bin/dbt /home/airflow/.local/bin/dbt

# Thư mục cache JAR của Spark; tạo sẵn để named volume kế thừa quyền của user airflow
RUN mkdir -p /home/airflow/.ivy2 /opt/airflow/data/gbif

# Code của project nằm ở /opt/airflow/src (được mount trong docker-compose)
ENV PYTHONPATH=/opt/airflow/src

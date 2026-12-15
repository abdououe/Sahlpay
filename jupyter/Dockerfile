FROM apache/spark:3.5.7

USER root

ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1
ENV SPARK_HOME=/opt/spark
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3
ENV PYTHONPATH=/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
ENV HOME=/home/spark

RUN apt-get update && \
    apt-get install -y --no-install-recommends python3-pip && \
    rm -rf /var/lib/apt/lists/*

RUN python3 -m pip install --no-cache-dir \
    jupyterlab==4.2.5 \
    httpx==0.27.2 \
    kafka-python==2.2.15
ENV JAVA_TOOL_OPTIONS=-Duser.home=/home/spark
RUN mkdir -p /home/spark/.ivy2 && chown -R spark:spark /home/spark

WORKDIR /workspace

EXPOSE 8888

USER spark

CMD ["jupyter", "lab", \
     "--ip=0.0.0.0", \
     "--port=8888", \
     "--no-browser", \
     "--ServerApp.root_dir=/workspace"]

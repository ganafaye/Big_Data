FROM spark:4.1.4-scala2.13-java21-python3-ubuntu

USER root

# Installation du support des environnements virtuels Python
RUN apt-get update && \
    apt-get install -y --no-install-recommends python3-venv && \
    rm -rf /var/lib/apt/lists/*

# Environnement Python dédié à Spark
RUN python3 -m venv /opt/spark-venv

ENV PATH="/opt/spark-venv/bin:$PATH"
ENV PYSPARK_PYTHON=/opt/spark-venv/bin/python
ENV PYSPARK_DRIVER_PYTHON=/opt/spark-venv/bin/python

# Bibliothèques Big Data et Machine Learning
RUN pip install --no-cache-dir \
    numpy==1.26.4 \
    pandas==2.2.3 \
    scikit-learn==1.6.1 \
    pyarrow==19.0.1 \
    xgboost==3.0.4

# Répertoires du projet
RUN mkdir -p /opt/project/data \
    /opt/project/checkpoints && \
    chown -R spark:spark /opt/project /opt/spark-venv

USER spark

WORKDIR /opt/project

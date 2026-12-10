FROM spark:4.1.4-scala2.13-java21-python3-ubuntu

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends python3-venv && \
    rm -rf /var/lib/apt/lists/*

RUN python3 -m venv /opt/venv

ENV PATH="/opt/venv/bin:$PATH"
ENV PYTHONPATH="/opt/spark/python:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.9-src.zip"

RUN pip install --no-cache-dir \
    jupyterlab \
    numpy==1.26.4 \
    pandas==2.2.3 \
    scikit-learn==1.6.1 \
    pyarrow==19.0.1 \
    xgboost==3.0.4

RUN mkdir -p \
    /opt/project/notebooks \
    /opt/project/data \
    /opt/project/results \
    /tmp/jupyter-home \
    /tmp/jupyter-runtime \
    /tmp/jupyter-config \
    /tmp/jupyter-data && \
    chown -R spark:spark \
    /opt/project /opt/venv \
    /tmp/jupyter-home /tmp/jupyter-runtime \
    /tmp/jupyter-config /tmp/jupyter-data

ENV HOME=/tmp/jupyter-home
ENV JUPYTER_RUNTIME_DIR=/tmp/jupyter-runtime
ENV JUPYTER_CONFIG_DIR=/tmp/jupyter-config
ENV JUPYTER_DATA_DIR=/tmp/jupyter-data

WORKDIR /opt/project
EXPOSE 8888

USER spark

CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser"]

FROM apache/airflow:2.9.2

# Instalar pacotes Python PRIMEIRO (como usuário airflow)
USER airflow

# Copiar requirements.txt e instalar dependências
COPY --chown=airflow:airflow airflow/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && \
    rm /tmp/requirements.txt

# Instalar pacotes adicionais específicos
RUN pip install --no-cache-dir \
    pyspark==3.5.0 \
    requests \
    pandas \
    pyarrow \
    apache-airflow-providers-apache-spark==5.0.0

# DEPOIS instalar Java (como root)
USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    default-jre-headless \
    procps && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Configurar JAVA_HOME de forma mais compatível
ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH=$JAVA_HOME/bin:$PATH

# Criar diretório data_lake com permissões corretas
RUN mkdir -p /opt/airflow/data_lake && \
    chmod -R 755 /opt/airflow/data_lake

# Obter o UID e GID do usuário airflow (que será criado depois)
# Vamos apenas garantir que o diretório tenha permissões amplas
RUN chmod -R 777 /opt/airflow/data_lake

# Voltar para airflow
USER airflow
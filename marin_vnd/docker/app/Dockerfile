FROM ubuntu:20.04

# Evitar prompts interativos durante a instalação
ENV DEBIAN_FRONTEND=noninteractive

# Instalar dependências básicas
RUN apt-get update && apt-get install -y \
    wget \
    curl \
    gnupg \
    software-properties-common \
    build-essential \
    openjdk-11-jdk \
    && rm -rf /var/lib/apt/lists/*

# Configurar JAVA_HOME
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
ENV PATH=$PATH:$JAVA_HOME/bin

# Instalar Python 3.8 e pip (versão padrão do Ubuntu 20.04)
# O Python 3.8 é o padrão no Ubuntu 20.04, garantindo a compatibilidade com o Spark 3.5.0
RUN apt-get update && apt-get install -y \
    python3 \
    python3-pip \
    python3-dev \
    && rm -rf /var/lib/apt/lists/*

# Criar link simbólico para python
RUN ln -s /usr/bin/python3 /usr/bin/python

# Instalar R, irace, Git , Vim, SSH
# ------------------------------------------------------------
# Instalar dependências do sistema
# ------------------------------------------------------------
RUN apt-get update && apt-get install -y \
    software-properties-common \
    dirmngr \
    gnupg \
    git \
    vim \
    openssh-client \
    wget \
    ca-certificates

# ------------------------------------------------------------
# Adicionar repositório oficial do CRAN para Ubuntu 20.04
# (fornece R >= 4.4.x)
# ------------------------------------------------------------
RUN wget -qO- https://cloud.r-project.org/bin/linux/ubuntu/marutter_pubkey.asc | apt-key add - && \
    add-apt-repository "deb https://cloud.r-project.org/bin/linux/ubuntu focal-cran40/"

# ------------------------------------------------------------
# Instalar R atualizado
# ------------------------------------------------------------
RUN apt-get update && apt-get install -y \
    r-base \
    r-base-dev

# ------------------------------------------------------------
# Instalar irace atualizado via install.packages()
# ------------------------------------------------------------
RUN R -e "install.packages('irace', repos='https://cloud.r-project.org')"

# Limpar cache
RUN rm -rf /var/lib/apt/lists/*

# Instalar bibliotecas Python para Spark e Cassandra
RUN pip3 install --no-cache-dir \
    pyspark==3.5.7 \
    cassandra-driver \
    pandas \
    numpy \
    jupyter \
    findspark

# Instalar pacotes R essenciais
RUN R -e "install.packages(c('sparklyr', 'dplyr', 'DBI'), repos='https://cloud.r-project.org/')"

# Criar diretório de trabalho
WORKDIR /workspace

# Expor porta do Jupyter (opcional)
EXPOSE 8888

# Comando padrão
CMD ["/bin/bash"]

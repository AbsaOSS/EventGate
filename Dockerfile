# build via (docker root = project root):
# docker build -t absaoss/eventgate:latest .
#
# build [with customizations] via (docker root = project root):
# docker build -t absaoss/eventgate:latest \
# --build-arg TRUSTED_SSL_CERTS=./myTrustedCertsStorage \
# --build-arg SASL_SSL_ARTIFACTS=./mySaslSslCredentials \
# .
#
# run locally via:
# docker run --platform=linux/arm64 -p 9000:8080 absaoss/eventgate:latest &
# 
# test via (provide payload):
# curl http://localhost:9000/2015-03-31/functions/function/invocations -d "{payload}"
#
# Deploy to AWS Lambda via ECR

FROM --platform=linux/arm64 ghcr.io/astral-sh/uv:0.13.9 AS uv

FROM --platform=linux/arm64 public.ecr.aws/lambda/python:3.13-arm64

# Directory with TRUSTED certs in PEM format
ARG TRUSTED_SSL_CERTS=./trusted_certs
# Artifacts for kerberized sasl_ssl
ARG SASL_SSL_ARTIFACTS=./sasl_ssl_artifacts

# Trusted certs
COPY $TRUSTED_SSL_CERTS /opt/certs/

# Production dependencies
COPY pyproject.toml uv.lock ${LAMBDA_TASK_ROOT}/

RUN --mount=from=uv,source=/uv,target=/usr/local/bin/uv \
  echo "######################################################" && \
  echo "### Import trusted certs before doing anything else ###" && \
  echo "######################################################" && \
    for CERT_PATH in "/opt/certs/"*.pem "/opt/certs/"*.crt; \
      do [ -e "$CERT_PATH" ] || continue; \
        cat "$CERT_PATH" >> /etc/pki/tls/certs/ca-bundle.crt; \
      done && \
  echo "###############################################" && \
  echo "### Install                                  ###" && \
  echo "### -> Basics                                 ###" && \
  echo "### -> GCC (some makefiles require cmd which)###" && \
  echo "### -> dependencies for kerberos SASL_SSL   ###" && \
  echo "### -> PostgreSQL dev headers (psycopg2)    ###" && \
  echo "##############################################" && \
    dnf install -y \
      wget tar xz bzip2-devel zlib-devel \
      which make gcc gcc-c++ \
      libffi-devel cyrus-sasl-devel cyrus-sasl-gssapi openssl-devel krb5-workstation postgresql-devel && \
  echo "#################" && \
  echo "### librdkafka ###" && \
  echo "#################" && \
    export UV_NO_CACHE=1 SSL_CERT_FILE=/etc/pki/tls/certs/ca-bundle.crt && \
    uv export --locked --no-dev --no-emit-project --output-file /tmp/eventgate-runtime-requirements.txt && \
    # Build librdkafka matching the confluent-kafka version resolved in uv.lock. \
    # The versions differ, so the librdkafka version is read from the confluent-kafka release notes. \
    CONFLUENT_KAFKA_VERSION=$(python -c 'import tomllib; data = tomllib.load(open("uv.lock", "rb")); print(next(p["version"] for p in data["package"] if p["name"] == "confluent-kafka"))') && \
    if ! LIBRD_KAFKA_VERSION=$(curl -fsS https://api.github.com/repos/confluentinc/confluent-kafka-python/releases/tags/v$CONFLUENT_KAFKA_VERSION \
      | grep -oP -m1 'based on librdkafka v?\K[0-9]+(\.[0-9]+)+'); then \
      echo "Could not determine librdkafka version"; exit 1; \
    fi && \
    mkdir -p /tmp/env-install-workdir/librdkafka && \
    cd /tmp/env-install-workdir/librdkafka && \
    wget --ca-certificate=/etc/pki/tls/certs/ca-bundle.crt https://github.com/confluentinc/librdkafka/archive/v${LIBRD_KAFKA_VERSION}.tar.gz && \
    tar -xf v${LIBRD_KAFKA_VERSION}.tar.gz && \
    cd /tmp/env-install-workdir/librdkafka/librdkafka-${LIBRD_KAFKA_VERSION} && \
    ./configure && make && make install && \
  echo "###################" && \
  echo "### uv installs ###" && \
  echo "###################" && \
    # The temporary export contains only locked runtime dependencies. \
    # --no-binary confluent-kafka forces source compilation against the system librdkafka \
    # built above, which includes Kerberos/GSSAPI support. The PyPI compiles without GSSAPI. \
    uv pip install --python /var/lang/bin/python3.13 \
      --target ${LAMBDA_TASK_ROOT} --require-hashes --no-deps \
      --no-binary confluent-kafka --no-binary psycopg2 \
      --requirements /tmp/eventgate-runtime-requirements.txt && \
  echo "##############" && \
  echo "### cleanup ###" && \
  echo "##############" && \
    cd /root && \
    rm /tmp/eventgate-runtime-requirements.txt && \
    rm -rf /tmp/env-install-workdir && \
  echo "##############" && \
  echo "### dnf clean ##" && \
  echo "##############" && \
    dnf clean all && \
    rm -rf /var/cache/dnf

# Lambda and SASL_SSL_Artifacts
COPY $SASL_SSL_ARTIFACTS /opt/sasl_ssl_artifacts/
COPY src $LAMBDA_TASK_ROOT/src
COPY conf $LAMBDA_TASK_ROOT/conf
COPY api.yaml $LAMBDA_TASK_ROOT/api.yaml

# Mark librdkafka to LD_LIBRARY_PATH  
# Kerberos default CCACHE override due to KEYRING issues
ENV \
  LD_LIBRARY_PATH=$LD_LIBRARY_PATH:/usr/local/lib \
  KRB5CCNAME=FILE:/tmp/krb5cc

# Run as non-root user (AVD-DS-0002).
# The base image has no shadow-utils, so register the user directly in
# /etc/passwd + /etc/group. Lambda only needs read access to the task root
# and write access to /tmp.
RUN echo 'app:x:1000:1000::/home/app:/sbin/nologin' >> /etc/passwd && \
    echo 'app:x:1000:' >> /etc/group && \
    mkdir -p /home/app && \
    chown -R 1000:1000 /home/app ${LAMBDA_TASK_ROOT} /opt/certs /opt/sasl_ssl_artifacts
USER 1000

# Set lambda entry point as CMD
CMD ["src.event_gate_lambda.lambda_handler"]

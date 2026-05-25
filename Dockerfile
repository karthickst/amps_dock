# syntax=docker/dockerfile:1
# AMPS server is shipped as a Linux x86-64 binary; force the platform so it
# also builds on Apple Silicon (Docker Desktop will use Rosetta / QEMU).
FROM --platform=linux/amd64 ubuntu:22.04

ARG AMPS_VERSION=5.3.5.94
ARG AMPS_DIR=AMPS-${AMPS_VERSION}-Release-Linux

ENV AMPS_HOME=/opt/amps \
    AMPS_CONFIG=/etc/amps/config.xml \
    DEBIAN_FRONTEND=noninteractive

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
        libaio1 \
        libnuma1 \
        ca-certificates \
        tzdata \
        tini \
        vim \
        net-tools \
        iproute2 \
 && rm -rf /var/lib/apt/lists/*

RUN groupadd -r amps \
 && useradd -r -g amps -d /var/lib/amps -s /usr/sbin/nologin amps \
 && mkdir -p ${AMPS_HOME} /var/lib/amps /var/log/amps /etc/amps \
 && chown -R amps:amps /var/lib/amps /var/log/amps /etc/amps

COPY --chown=amps:amps ${AMPS_DIR}/ ${AMPS_HOME}/

ENV PATH=${AMPS_HOME}/bin:${PATH} \
    LD_LIBRARY_PATH=${AMPS_HOME}/lib

COPY --chown=root:root docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod +x /usr/local/bin/docker-entrypoint.sh

WORKDIR /var/lib/amps
USER amps

# 9007 = default client/messaging port, 8085 = default admin HTTP port
EXPOSE 9007 8085

ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/docker-entrypoint.sh"]
CMD ["ampServer", "/etc/amps/config.xml"]

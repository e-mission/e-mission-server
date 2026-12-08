# python 3
FROM ubuntu:jammy-20261110

MAINTAINER K. Shankari (k.shankari@nlr.gov)

LABEL org.opencontainers.image.source=https://github.com/e-mission/e-mission-server

WORKDIR /usr/src/app

COPY . .

RUN apt-get -y -qq update \
    && apt-get install -y -qq ca-certificates curl git jq \
    && apt-get -y upgrade \
    && bash ./.docker/setup_config.sh \
    && apt-get -y remove --purge build-essential curl git \
    && apt-get -y autoremove --purge \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/*

# #declare environment variables
ENV DB_HOST='db'
ENV WEB_SERVER_HOST=0.0.0.0

ENV LIVERELOAD_SRC=''
ENV STUDY_CONFIG=''
RUN chmod u+x ./.docker/docker_start_script.sh

EXPOSE 8080

CMD ["/bin/bash", "./.docker/docker_start_script.sh"]

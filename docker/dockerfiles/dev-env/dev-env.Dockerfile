# This docker file build the StarRocks development environment with all the tooling, dependencies libraries and
# maven dependencies pre-installed.
# Please run this command from the git repo root directory to build:
#    # load STARLET_ARTIFACTS_TAG env
#    . thirdparty/starlet-artifacts-version.sh
#    DOCKER_BUILDKIT=1 docker build --rm=true --build-arg starlet_tag=$STARLET_ARTIFACTS_TAG -f docker/dockerfiles/dev-env/dev-env.Dockerfile -t starrocks/dev-env-ubuntu:<tag> .
#
#  `distro` argument can be specified to build for a different linux distribution other than default `ubuntu`.
#  For example, build centos7 dev-env with following commands
#    DOCKER_BUILDKIT=1 docker build --rm=true --build-arg distro=centos7 --build-arg starlet_tag=$STARLET_ARTIFACTS_TAG -f docker/dockerfiles/dev-env/dev-env.Dockerfile -t dev-env-centos7:latest .
#
#  Supported linux distribution are: centos7, ubuntu

# whether prebuild starrocks maven project and cache the maven artifacts
# value: true | false
# default: false
ARG prebuild_maven=false
# whether pre download thirdparty all-in-one tarball before build
# value: true | false
# default: false
ARG predownload_thirdparty=false
ARG thirdparty_url=https://cdn-thirdparty.starrocks.com/starrocks-thirdparty-main-20240411.tar
ARG commit_id
# check thirdparty/starlet-artifacts-version.sh, to get the right tag
ARG starlet_tag=v3.4-rc5
# build for which linux distro: centos7|ubuntu
ARG distro=ubuntu
# Token to access artifacts in private github repositories.
ARG GITHUB_TOKEN
# the root directory to build the project
ARG BUILD_ROOT=/build

FROM starrocks/toolchains-${distro}:main-20240831 as base
ENV STARROCKS_THIRDPARTY=/var/local/thirdparty

WORKDIR /

FROM base as builder_stage1
# stage1: build thirdparty
ARG prebuild_maven
ARG predownload_thirdparty
ARG thirdparty_url
ARG GITHUB_TOKEN
ARG BUILD_ROOT

COPY . $BUILD_ROOT
RUN if test "x$predownload_thirdparty" = "xtrue" ; then \
        wget --progress=dot:mega --tries=3 --read-timeout=60 --connect-timeout=15 --no-check-certificate ${thirdparty_url} -O thirdparty.tar ; \
        mkdir -p ${BUILD_ROOT}/thirdparty/src && tar -xf thirdparty.tar -C ${BUILD_ROOT}/thirdparty/src ; \
    fi
RUN mkdir -p $STARROCKS_THIRDPARTY/installed && cd ${BUILD_ROOT}/thirdparty && \
     PARALLEL=`nproc` GH_TOKEN=${GITHUB_TOKEN} ./build-thirdparty.sh && cp -r installed $STARROCKS_THIRDPARTY/
# create empty maven directories
RUN mkdir -p /root/.m2 /root/.mvn


FROM builder_stage1 as build_prebuild_mvn_true
ARG BUILD_ROOT
# set the maven settings and download the dependency jars
RUN cp -a ${BUILD_ROOT}/docker/dockerfiles/dev-env/mvn/* /root/.mvn/ ; \
        export MAVEN_OPTS='-Dmaven.artifact.threads=128' ; cd ${BUILD_ROOT} ; ./build.sh --fe || true ; \
        cd java-extensions ; mvn package -DskipTests || true

FROM builder_stage1 as build_prebuild_mvn_false
# do nothing


FROM build_prebuild_mvn_${prebuild_maven} as build_stage2
# build_stage2: prebuild maven dependencies, could be no-op if prebuild_maven=false


FROM starrocks/starlet-artifacts-ubuntu22:${starlet_tag} as starlet-ubuntu
FROM starrocks/starlet-artifacts-centos7:${starlet_tag} as starlet-centos7
# determine which artifacts to use
FROM starlet-${distro} as starlet
ARG BUILD_ROOT
# remove unnecessary and big starlet dependencies
COPY --from=builder_stage1 ${BUILD_ROOT}/docker/dockerfiles/dev-env/starlet_exclude.txt .
RUN while read line; do \
        if [[ "$line" == \#* ]] ; then \
            continue ; \
        fi ; \
        rm -rvf /release/$line ; \
    done < starlet_exclude.txt

FROM base as builder_stage2

RUN apt-get update && apt-get install -y ninja-build && apt-get install -y build-essential && apt-get install -y curl && apt-get install -y gdb && apt-get install -y git

# Set non-interactive mode to avoid interactive prompts during package installation
ENV DEBIAN_FRONTEND=noninteractive

# Update the package list and install prerequisites
RUN apt-get update && apt-get install -y \
    build-essential \
    curl \
    file \
    git \
    sudo \
    && rm -rf /var/lib/apt/lists/*

# Create a non-root user and grant sudo access
RUN useradd -m -s /bin/bash brew && echo "brew ALL=(ALL) NOPASSWD:ALL" >> /etc/sudoers

# Create the Homebrew directory and give ownership to the non-root user
RUN mkdir -p /home/linuxbrew/.linuxbrew && chown -R brew:brew /home/linuxbrew

# Switch to the non-root user
USER brew
WORKDIR /home/brew

# Set the Homebrew installation directory
ENV HOMEBREW_PREFIX="/home/linuxbrew/.linuxbrew"
ENV PATH="${HOMEBREW_PREFIX}/bin:${HOMEBREW_PREFIX}/sbin:${PATH}"

# Install Homebrew
RUN git clone https://github.com/Homebrew/brew ${HOMEBREW_PREFIX}/Homebrew && \
    mkdir ${HOMEBREW_PREFIX}/bin && \
    ln -s ${HOMEBREW_PREFIX}/Homebrew/bin/brew ${HOMEBREW_PREFIX}/bin/brew && \
    eval "$(${HOMEBREW_PREFIX}/bin/brew shellenv)" && \
    brew update && \
    brew upgrade

# Install CMake using Homebrew
RUN brew install cmake ninja


# Verify installation
RUN cmake --version

USER root 

#Install the correttojdk
FROM amazonlinux:2 as correttojdk

ARG version=17.0.14.7-1
# The logic and code related to Fingerprint is contributed by @tianon in a Github PR's Conversation
# Comment = https://github.com/docker-library/official-images/pull/7459#issuecomment-592242757
# PR = https://github.com/docker-library/official-images/pull/7459
RUN set -eux \
    && export GNUPGHOME="$(mktemp -d)" \
    && curl -fL -o corretto.key https://yum.corretto.aws/corretto.key \
    && gpg --batch --import corretto.key \
    && gpg --batch --export --armor '6DC3636DAE534049C8B94623A122542AB04F24E3' > corretto.key \
    && rpm --import corretto.key \
    && rm -r "$GNUPGHOME" corretto.key \
    && curl -fL -o /etc/yum.repos.d/corretto.repo https://yum.corretto.aws/corretto.repo \
    && grep -q '^gpgcheck=1' /etc/yum.repos.d/corretto.repo \
    && echo "priority=9" >> /etc/yum.repos.d/corretto.repo \
    && yum install -y java-17-amazon-corretto-devel-$version \
    && (find /usr/lib/jvm/java-17-amazon-corretto -name src.zip -delete || true) \
    && yum install -y fontconfig \
    && yum clean all

FROM base as dev-env
# Final stage: collect all artifacts
ARG commit_id
LABEL org.opencontainers.image.source="https://github.com/StarRocks/starrocks"
LABEL com.starrocks.commit=${commit_id:-"UNKNOWN"}
ENV STARLET_INSTALL_DIR=$STARROCKS_THIRDPARTY/installed/starlet
ENV CMAKE_GENERATOR=Ninja

# Set the Homebrew installation directory
ENV HOMEBREW_PREFIX="/home/linuxbrew/.linuxbrew"
ENV PATH=$STARROCKS_GCC_HOME/bin:${HOMEBREW_PREFIX}/bin:${HOMEBREW_PREFIX}/sbin:$PATH

# Copy third-party dependencies
COPY --from=build_stage2 $STARROCKS_THIRDPARTY $STARROCKS_THIRDPARTY
COPY --from=builder_stage2 /home /home
COPY --from=correttojdk  /usr/lib/jvm/java-17-amazon-corretto /usr/lib/jvm/java-17-amazon-corretto

ENV LANG=C.UTF-8
ENV JAVA_HOME=/usr/lib/jvm/java-17-amazon-corretto

RUN update-alternatives --install /usr/bin/java java /usr/lib/jvm/java-17-amazon-corretto/bin/java 1 \
    && update-alternatives --set java /usr/lib/jvm/java-17-amazon-corretto/bin/java

COPY --from=builder_stage2 /etc/sudoers /etc/sudoers
# Copy maven dependencies
COPY --from=build_stage2 /root/.m2 /root/.m2/
COPY --from=build_stage2 /root/.mvn /root/.mvn/
# Copy starlet dependencies
COPY --from=starlet /release $STARLET_INSTALL_DIR

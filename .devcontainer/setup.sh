#!/bin/bash

export STARROCKS_HOME=/workspace

source ${STARROCKS_HOME}/bin/common.sh
apt update
apt install -y clangd-12
update-alternatives --install /usr/bin/clangd clangd /usr/bin/clangd-12 100
apt install -y mysql-client
apt install -y wget

# Uncomment the following lines to set native section
export LD_LIBRARY_PATH=$STARROCKS_HOME/lib/hadoop/native:$LD_LIBRARY_PATH

# NOTE: JAVA_HOME must be configured if using HDFS scan, like hive external table
if [ "$JAVA_HOME" = "" ]; then
    echo "export LD_LIBRARY_PATH=/lib/jvm/server:/lib/jvm:$LD_LIBRARY_PATH" | tee -a ~/.bashrc > /dev/null
else
    java_version=$(jdk_version)
    if [[ $java_version -gt 8 ]]; then
        echo "export LD_LIBRARY_PATH=$JAVA_HOME/lib/server:$JAVA_HOME/lib:$LD_LIBRARY_PATH" | tee -a ~/.bashrc > /dev/null
    elif [[ -d "$JAVA_HOME/jre" ]]; then
        echo "export LD_LIBRARY_PATH=$JAVA_HOME/jre/lib/$ARCH/server:$JAVA_HOME/jre/lib/$ARCH:$LD_LIBRARY_PATH" | tee -a ~/.bashrc > /dev/null
    else
        echo "export LD_LIBRARY_PATH=$JAVA_HOME/lib/$ARCH/server:$JAVA_HOME/lib/$ARCH:$LD_LIBRARY_PATH" | tee -a ~/.bashrc > /dev/null
    fi
fi

echo "export UDF_RUNTIME_DIR=./" | tee -a ~/.bashrc > /dev/null

${STARROCKS_HOME}/setup.sh


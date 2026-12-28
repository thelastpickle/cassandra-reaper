#!/bin/sh
# The config-writing lines of entrypoint.sh's cassandra-reaper branch (master 86623305), in its
# order, without configure-jmx-credentials.sh (left out by the spec), then the rendered file on
# stdout. The capture tool runs it in the bash:5 image with the scripts mounted where the Java
# Dockerfile ADDs them.
# The Java image's `apk add bash` puts bash at /bin/bash, where the scripts' #! looks; the
# bash:5 image has it at /usr/local/bin/bash only.
[ -e /bin/bash ] || ln -s /usr/local/bin/bash /bin/bash
mkdir -p /etc/cassandra-reaper/config

cp /etc/cassandra-reaper/cassandra-reaper.yml /etc/cassandra-reaper/config/cassandra-reaper.yml

/usr/local/bin/configure-authentication.sh
/usr/local/bin/configure-persistence.sh
/usr/local/bin/configure-metrics.sh
/usr/local/bin/configure-server.sh

cat /etc/cassandra-reaper/config/cassandra-reaper.yml

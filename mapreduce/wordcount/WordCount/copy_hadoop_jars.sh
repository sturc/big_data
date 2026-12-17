#!/bin/bash

docker cp hadoop:/hadoop-3.4.3/share/hadoop/common/hadoop-common-3.4.3.jar lib/
docker cp hadoop:/hadoop-3.4.3/share/hadoop/mapreduce/hadoop-mapreduce-client-common-3.4.3.jar lib/
docker cp hadoop:/hadoop-3.4.3/share/hadoop/mapreduce/hadoop-mapreduce-client-core-3.4.3.jar lib/

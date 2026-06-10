#!/usr/bin/env bash

pkill -f 'org.apache.hive.service.server.HiveServer2' || true
jps

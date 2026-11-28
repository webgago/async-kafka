#!/usr/bin/env bash
# Removes the security test broker container (and its anonymous volumes). Touches nothing else.
docker rm -fv asynckafka-m8

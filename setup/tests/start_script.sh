#!/bin/bash
set -e

cd /usr/src/app
echo "${DB_HOST:-}"
source setup/activate.sh
./runAllTests.sh

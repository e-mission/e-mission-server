#!/bin/bash 

source setup/checks/check_for_conda.sh

conda env update --name emission --file setup/environment.yml
python bin/deploy/push_conf.py
python bin/deploy/model_copy.py

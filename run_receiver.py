#!/usr/bin/env python3
"""启动器：在 -I 隔离模式下把仓库根加入 sys.path，再运行 logfwd.receiver。"""
import os
import runpy
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
runpy.run_module("logfwd.receiver", run_name="__main__", alter_sys=True)

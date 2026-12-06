"""logfwd — 本地日志代理演示项目。

组件:
  writer    真实日志进程（按大小滚动，保留有限个旧文件）
  receiver  TCP 接收端（支持 flaky 断线模式、持久化）
  agent     日志代理（读文件 -> spool -> 分批发送 -> ACK 回收 -> 滚动处理）
  verify    重启连续性 / 缺口对账
  demo      端到端对比实验驱动

仅依赖 Python 3.11 标准库。
"""

__version__ = "1.0.0"

"""内置用例脚本：快速退出样例。

不做任何 sleep，启动后立即打印并以退出码 0 结束。
用于验证：进程确实启动、只是退出极快时，调度器仍按退出码正常判定为通过，
不会因为 pid/进程组在读取前已被回收而误报“执行异常”。
"""
import sys


def main() -> int:
    print("[quick_exit_pass] 快速自检：运行环境就绪，立即退出（exit 0）", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

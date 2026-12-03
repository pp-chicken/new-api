"""构建当前 new-api 工作区，并通过同级 image-loader 项目发布到 iCloud。"""
import fcntl
import os
from pathlib import Path
import subprocess
import sys


def main():
    project = Path(__file__).resolve().parents[1]
    loader = Path(os.environ.get('IMAGE_LOADER_DIR', project.parent / 'image-loader'))
    publisher = loader / 'scripts/publish-icloud.py'
    if sys.platform != 'darwin':
        sys.exit('请在已登录 iCloud 的 Mac 上运行。在 IDE 运行配置中选择本机。')
    if not publisher.is_file():
        sys.exit(f'找不到发布脚本 {publisher}，请将 IMAGE_LOADER_DIR 指向 image-loader 项目目录。')

    # 多个发布共用 new-api:local，打包前必须保持这个标签指向本次构建。
    locks = loader / 'artifacts/icloud-tools'
    locks.mkdir(parents=True, exist_ok=True)
    with (locks / 'new-api-local.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            sys.exit('已有 new-api 发布正在进行，请等待其结束。')
        subprocess.run(
            [str(project / 'build-docker.sh'), '--tag', 'local', '--platform', 'linux/amd64', '--no-export'],
            cwd=project, env={**os.environ, 'BUILDX_NO_DEFAULT_ATTESTATIONS': '1'}, check=True,
        )
        subprocess.run(
            [sys.executable, '-u', str(publisher), '--image', 'new-api:local',
             '--platform', 'linux/amd64', '--app-url', 'https://image-loader.jizw.net'],
            check=True,
        )


if __name__ == '__main__':
    try:
        main()
    except subprocess.CalledProcessError as error:
        sys.exit(error.returncode if error.returncode > 0 else 1)
    except KeyboardInterrupt:
        sys.exit(130)

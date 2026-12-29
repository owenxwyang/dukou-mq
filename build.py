"""Build the standalone Java broker with a JDK and the Python standard library."""
from pathlib import Path
import os
import shutil
import subprocess
import tempfile
import zipfile


def main():
    root = Path(__file__).resolve().parent
    source = root / "src" / "main"
    javac = shutil.which("javac")
    if not javac:
        raise SystemExit("找不到 javac。请安装 JDK 后设置 JAVA_HOME。")
    with tempfile.TemporaryDirectory(prefix=".dukou-build-", dir=root) as temp:
        classes = Path(temp) / "classes"
        classes.mkdir()
        files = sorted(str(p) for p in (source / "java").rglob("*.java"))
        subprocess.run([javac, "-encoding", "UTF-8", "-d", str(classes), *files], check=True)
        jar = Path(temp) / "dukou.jar"
        with zipfile.ZipFile(jar, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("META-INF/MANIFEST.MF", "Manifest-Version: 1.0\r\nMain-Class: mq.Main\r\n\r\n")
            for folder in (classes, source / "resources"):
                for file in sorted(folder.rglob("*")):
                    if file.is_file():
                        archive.write(file, file.relative_to(folder).as_posix())
        os.replace(jar, root / "dukou.jar")
    print("已构建 dukou.jar，运行 sh demo.sh 开始演示。")


if __name__ == "__main__":
    main()

"""Build a small Redis Linux initramfs for Windows hosts without hardware virtualization."""

import gzip
import io
import shutil
import stat
import subprocess
import tarfile
import urllib.request
from pathlib import Path

ALPINE = "https://dl-cdn.alpinelinux.org/alpine/v3.22"
QEMU_URL = "https://qemu.weilnetz.de/w64/qemu-w64-setup-20260811.exe"


def download(url: str, target: Path):
    if target.exists():
        return
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_suffix(target.suffix + ".part")
    print(f"Downloading {target.name}", flush=True)
    with urllib.request.urlopen(url, timeout=90) as response, partial.open("wb") as output:
        shutil.copyfileobj(response, output)
    partial.replace(target)


def prepare_qemu(cache: Path) -> Path:
    executable = cache / "qemu/qemu-system-x86_64.exe"
    if executable.exists():
        return executable
    seven_zip = shutil.which("7z") or str(Path("C:/Program Files/7-Zip/7z.exe"))
    if not Path(seven_zip).exists():
        raise RuntimeError("Install 7-Zip from 7-zip.org, or put 7z.exe on PATH")
    installer = cache / "qemu-setup.exe"
    download(QEMU_URL, installer)
    subprocess.run(
        [seven_zip, "x", str(installer), f"-o{cache / 'qemu'}", "-y"],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    if not executable.exists():
        raise RuntimeError("QEMU archive did not contain qemu-system-x86_64.exe")
    return executable


def prepare_redis(cache: Path) -> tuple[Path, Path]:
    cache.mkdir(parents=True, exist_ok=True)
    kernel, image = cache / "vmlinuz-virt", cache / "redis-initramfs.gz"
    if kernel.exists() and image.exists():
        return kernel, image
    download(f"{ALPINE}/releases/x86_64/netboot/vmlinuz-virt", kernel)
    original = cache / "initramfs-virt"
    download(f"{ALPINE}/releases/x86_64/netboot/initramfs-virt", original)
    entries = {}
    data, offset = gzip.decompress(original.read_bytes()), 0
    while data[offset : offset + 6] == b"070701":
        header = data[offset : offset + 110]
        mode = int(header[14:22], 16)
        size, name_size = int(header[54:62], 16), int(header[94:102], 16)
        name = data[offset + 110 : offset + 110 + name_size - 1].decode()
        start = (offset + 110 + name_size + 3) // 4 * 4
        offset = (start + size + 3) // 4 * 4
        if name == "TRAILER!!!":
            break
        entries[name] = (mode, data[start : start + size])
    if "bin/busybox" not in entries:
        raise RuntimeError("Alpine initramfs layout was not recognized")
    packages, providers = {}, {}
    for repo in ("main", "community"):
        index_file = cache / f"APKINDEX-{repo}.tar.gz"
        download(f"{ALPINE}/{repo}/x86_64/APKINDEX.tar.gz", index_file)
        with tarfile.open(index_file) as archive:
            index = archive.extractfile("APKINDEX").read().decode()
        for block in index.split("\n\n"):
            fields = dict(line.split(":", 1) for line in block.splitlines() if ":" in line)
            if "P" in fields:
                fields["repo"] = repo
                packages[fields["P"]] = fields
                for provided in fields.get("p", "").split():
                    providers[provided.split("=")[0]] = fields["P"]
    seen = set()

    def add_package(name):
        if name in seen:
            return
        seen.add(name)
        package = packages[name]
        for dependency in package.get("D", "").split():
            if dependency.startswith("so:"):
                add_package(providers[dependency])
        filename = f"{name}-{package['V']}.apk"
        target = cache / filename
        download(f"{ALPINE}/{package['repo']}/x86_64/{filename}", target)
        with tarfile.open(
            fileobj=io.BytesIO(target.read_bytes()), mode="r:gz", ignore_zeros=True
        ) as archive:
            for member in archive:
                if member.name.startswith("."):
                    continue
                if member.isdir():
                    entries[member.name.rstrip("/")] = (stat.S_IFDIR | member.mode, b"")
                elif member.issym():
                    entries[member.name] = (stat.S_IFLNK | member.mode, member.linkname.encode())
                elif member.isfile():
                    entries[member.name] = (
                        stat.S_IFREG | member.mode,
                        archive.extractfile(member).read(),
                    )
        print(f"Bundled {filename}", flush=True)

    add_package("redis")
    entries["init"] = (
        stat.S_IFREG | 0o755,
        b"""#!/bin/busybox sh
export PATH=/usr/sbin:/usr/bin:/sbin:/bin
/bin/busybox mount -t proc proc /proc
/bin/busybox mount -t sysfs sysfs /sys
/bin/busybox mount -t devtmpfs devtmpfs /dev
/bin/busybox mkdir -p /tmp /run
/bin/busybox modprobe e1000
/bin/busybox ifconfig lo 127.0.0.1 up
/bin/busybox ifconfig eth0 10.0.2.15 netmask 255.255.255.0 up
/bin/busybox route add default gw 10.0.2.2
echo 1 > /proc/sys/vm/overcommit_memory
echo CHRONOS_REDIS_VM_READY
redis-server --bind 0.0.0.0 --port 6379 --protected-mode no --save "" --appendonly no --dir /tmp
exec /bin/busybox sh
""",
    )
    for name in list(entries):
        for parent in Path(name).parents:
            parent_name = parent.as_posix()
            if parent_name != ".":
                entries.setdefault(parent_name, (stat.S_IFDIR | 0o755, b""))
    archive_data = bytearray()

    def append(name, mode, content, inode):
        encoded = name.encode() + b"\0"
        fields = [inode, mode, 0, 0, 1, 0, len(content), 0, 0, 0, 0, len(encoded), 0]
        archive_data.extend(b"070701" + "".join(f"{value:08x}" for value in fields).encode())
        archive_data.extend(encoded)
        archive_data.extend(b"\0" * (-len(archive_data) % 4))
        archive_data.extend(content)
        archive_data.extend(b"\0" * (-len(archive_data) % 4))

    for inode, (name, (mode, content)) in enumerate(sorted(entries.items()), 1):
        append(name, mode, content, inode)
    append("TRAILER!!!", 0, b"", len(entries) + 1)
    image.write_bytes(gzip.compress(bytes(archive_data), compresslevel=3))
    return kernel, image

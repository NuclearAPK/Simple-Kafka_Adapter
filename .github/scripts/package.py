"""Assemble the tested GitHub Actions artifacts into a Native API bundle."""
import re
import shutil
import struct
import xml.etree.ElementTree as ET
from pathlib import Path

artifacts = Path("artifacts")
bundle = Path("bundle")
bundle.mkdir()
header = Path("src/SimpleKafka1C.h").read_text(encoding="utf-8")
version = re.search(r'Version\[\]\s*=\s*u8"(\d+\.\d+\.\d+)"', header)[1].replace(".", "_")
root = ET.Element("bundle", xmlns="http://v8.1c.ru/8.2/addin/bundle", name="SimpleKafka1C")


def add_library(source, name, system, *architectures):
    shutil.copyfile(source, bundle / name)
    for arch in architectures:
        ET.SubElement(root, "component", os=system, path=name, type="native", arch=arch)


for target, arch, machine, bits in (("x86", "i386", 0x14C, 32), ("x64", "x86_64", 0x8664, 64)):
    dll = artifacts / f"windows-{target}" / "SimpleKafka1C.dll"
    with dll.open("rb") as stream:
        stream.seek(0x3C)
        stream.seek(struct.unpack("<I", stream.read(4))[0])
        if struct.unpack("<4sH", stream.read(6)) != (b"PE\0\0", machine):
            raise ValueError(f"Expected {target} DLL in {dll}")
    add_library(dll, f"SimpleKafka1C{bits}_{version}.dll", "Windows", arch)

so, = (artifacts / "linux-x64").glob("*.so")
with so.open("rb") as stream:
    elf = stream.read(20)
    if elf[:6] != b"\x7fELF\x02\x01" or elf[18:20] != b"\x3e\x00":
        raise ValueError(f"Expected x86_64 ELF in {so}")
add_library(so, f"SimpleKafka1C64_{version}.so", "Linux", "x86_64")

# lipo and codesign have already verified both slices on the macOS runner.
dylib = artifacts / "SimpleKafka1C-macOS-universal" / f"SimpleKafka1C_MacOS_{version}.dylib"
add_library(dylib, dylib.name, "MacOS", "x86_64", "ARM64")
ET.indent(root)
ET.ElementTree(root).write(bundle / "MANIFEST.XML", encoding="utf-8", xml_declaration=True)
print(ET.tostring(root, encoding="unicode"))

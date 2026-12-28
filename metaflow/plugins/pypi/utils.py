import platform
import sys

if sys.version_info < (3, 6):

    class Tags:
        __getattr__ = lambda self, name: (_ for _ in ()).throw(
            Exception("packaging.tags is not avaliable for Python < 3.6")
        )

    tags = Tags()
    parse_wheel_filename = lambda: (_ for _ in ()).throw(
        RuntimeError("packaging.utils is not avaliable for Python < 3.6")
    )
else:
    from metaflow._vendor.packaging import tags
    from metaflow._vendor.packaging.utils import parse_wheel_filename

from urllib.parse import unquote

from metaflow.exception import MetaflowException

MICROMAMBA_URL = "https://micro.mamba.pm/api/micromamba/{platform}/{version}"
MICROMAMBA_MIRROR_URL = "https://micromamba.outerbounds.sh/{platform}/{version}.tar.bz2"


def conda_platform():
    # Returns the conda platform for the Python interpreter
    _32_bit_interpreter = sys.maxsize <= 2**32
    if platform.system() == "Linux":
        if platform.machine() in ("aarch64", "arm64"):
            return "linux-aarch64"
        elif _32_bit_interpreter:
            return "linux-32"
        else:
            return "linux-64"
    elif platform.system() == "Darwin":
        if platform.machine() == "arm64":
            return "osx-arm64"
        elif _32_bit_interpreter:
            return "osx-32"
        else:
            return "osx-64"


def markers_from_platform(platform):
    plat, mach = platform.split("-")

    platform_system = {"osx": "Darwin", "linux": "Linux"}.get(plat)
    platform_machine = {
        "32": "x86",
        "64": "x86_64",
        "arm64": "aarch64",
        "aarch64": "aarch64",
    }.get(mach)

    markers = {
        k: v
        for k, v in {
            "platform_system": platform_system,
            "platform_machine": platform_machine,
        }.items()
        if v is not None
    }
    return markers


def wheel_tags(wheel):
    _, _, _, tags = parse_wheel_filename(wheel)
    return list(tags)


def pip_tags(python_version, mamba_platform, freetheaded=False):
    # Returns a list of pip tags containing (implementation, platforms, abis) tuples
    # assuming a CPython implementation for Python interpreter.

    # Inspired by https://github.com/pypa/pip/blob/0442875a68f19b0118b0b88c747bdaf6b24853ba/src/pip/_internal/utils/compatibility_tags.py
    py_version = tuple(map(int, python_version.split(".")[:2]))
    glibc_tags = [
        "_2_17",
        "_2_18",
        "_2_19",
        "_2_20",
        "_2_21",
        "_2_23",
        "_2_24",
        "_2_25",
        "_2_26",
        "_2_27",
        "_2_28",
        "_2_29",
        "_2_30",
        "_2_31",
        "_2_32",
        "_2_33",
        "_2_34",
        "_2_35",
        "_2_36",
        "_2_37",
        "_2_38",
    ]
    if mamba_platform == "linux-64":
        platforms = [
            "manylinux%s_x86_64" % s
            for s in [
                "1",
                "2010",
                "2014",
            ]
            + glibc_tags
        ]
        platforms.append("linux_x86_64")
    elif mamba_platform == "linux-aarch64":
        platforms = [
            "manylinux%s_aarch64" % s
            for s in [
                "2014",
            ]
            + glibc_tags
        ]
        platforms.append("linux_aarch64")
    elif mamba_platform == "osx-64":
        platforms = tags.mac_platforms(arch="x86_64")
    elif mamba_platform == "osx-arm64":
        platforms = tags.mac_platforms(arch="arm64")
    else:
        raise MetaflowException("Unsupported platform: %s" % mamba_platform)

    interpreter = "cp%s" % ("".join(map(str, py_version)))

    abis = tags._cpython_abis(py_version)
    if freetheaded:
        abis = [f"{abi}t" for abi in abis]

    supported = []
    supported.extend(tags.cpython_tags(py_version, abis, platforms))
    supported.extend(tags.compatible_tags(py_version, interpreter, platforms))
    return supported


def parse_filename_from_url(url):
    # Separate method as it might require additional checks for the parsing.
    filename = url.split("/")[-1]
    return unquote(filename)

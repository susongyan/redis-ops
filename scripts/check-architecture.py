#!/usr/bin/env python3
"""Fast source-import and direct Maven dependency checks. Does not boot any service."""
import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PREFIX = "io.github.susongyan.redisops."
# These are allowed dependency directions, not a requirement to import every lower layer.
LAYERS = {
    "common": set(),
    "domain": {"common"},
    "application": {"domain", "common", "contract"},
    "api": {"application", "domain", "common", "contract"},
    "infrastructure": {"application", "domain", "common", "contract"},
    "bootstrap": {"api", "infrastructure", "application", "domain", "common", "contract"},
    "contract": set(),
    "protocol": {"contract"},
    "service": {"protocol", "contract"},
}
MODULES = {layer: ROOT / "redis-ops-platform" / layer for layer in LAYERS}
MODULES.update(contract=ROOT / "redis-ops-sync-contract",
               protocol=ROOT / "redis-ops-sync-worker/sync-protocol",
               service=ROOT / "redis-ops-sync-worker/sync-service")
SQL_REDIS = ("io.lettuce.", "redis.clients.", "org.redisson.", "org.apache.ibatis.", "org.mybatis.",
             "org.springframework.jdbc.", "org.springframework.data.redis.", "java.sql.", "javax.sql.")
FRAMEWORK = ("org.springframework.", "java.net.Socket", "java.net.ServerSocket", "java.nio.channels.SocketChannel")
IMPORT = re.compile(r"\bimport\s+(?:static\s+)?([\w.*]+)\s*;")
NON_CODE = re.compile(r'//[^\n]*|/\*.*?\*/|""".*?"""|"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'', re.S)


def local_layer(name):
    if not name.startswith(PREFIX):
        return None
    suffix = name[len(PREFIX):]
    if suffix.startswith("platform."):
        return suffix.split(".")[1]
    if suffix.startswith("sync.contract."):
        return "contract"
    if suffix.startswith("worker.protocol."):
        return "protocol"
    if suffix.startswith("worker."):
        return "service"
    return "unknown"


def forbidden(layer, name, target):
    if target and target != layer and target not in LAYERS[layer]:
        return True
    if layer in ("common", "domain", "protocol", "contract") and name.startswith(FRAMEWORK):
        return True
    return layer in ("common", "domain", "application", "protocol", "contract") and name.startswith(SQL_REDIS)


def check():
    poms = {layer: ET.parse(path / "pom.xml").getroot() for layer, path in MODULES.items()}
    artifacts = {pom.findtext("{*}artifactId"): layer for layer, pom in poms.items()}
    count = 0
    errors = []
    for layer, module in MODULES.items():
        for dep in poms[layer].findall("{*}dependencies/{*}dependency"):
            if dep.findtext("{*}scope") == "test":
                continue
            artifact = dep.findtext("{*}artifactId")
            group = dep.findtext("{*}groupId")
            if forbidden(layer, group + ".", artifacts.get(artifact)):
                errors.append(f"{module.relative_to(ROOT)}/pom.xml -> {artifact}")
        files = sorted((module / "src/main/java").rglob("*.java"))
        if not files:
            errors.append(f"missing sources for {layer}")
        count += len(files)
        for file in files:
            code = NON_CODE.sub(" ", file.read_text(encoding="utf-8"))
            for name in IMPORT.findall(code):
                if forbidden(layer, name, local_layer(name)):
                    errors.append(f"{file.relative_to(ROOT)} -> {name}")
    print(f"architecture: {len(poms)} modules, {count} Java sources, {len(errors)} violations")
    for error in errors:
        print(error, file=sys.stderr)
    return int(bool(errors))


if __name__ == "__main__":
    sys.exit(check())

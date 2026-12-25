import pytest

from metax_probe import collect

ID = "12345678-abcd-1234-0000-123456789abc"
NATIVE = """| 0 MetaX C500 | 0000:08:00.0 | 12% Native |
| 45C 70W / 350W | 123/32768 MiB | |
| GPU PID Process Name GPU Memory |
| Usage(MiB) |
| 0 123 python worker 100 MiB |
+---------------------+"""


def read(*args):
    return {("-L",): f"GPU#0 MXC500 Available (UUID: GPU-{ID})",
            ("sgpu", "--show-mode"): "sgpu mode : Disabled", (): NATIVE}[args]


def test_native(monkeypatch):
    import os
    with pytest.raises(ValueError, match="confirmation"):
        monkeypatch.delenv("ENGINE_METAX_EXCLUSIVE", raising=False)
        collect(read=read)
    monkeypatch.setenv("ENGINE_METAX_EXCLUSIVE", "1")
    monkeypatch.setattr(os, "getpgid", lambda pid: 7, raising=False)
    data = collect("MX-"+ID, read=read)
    assert data["pids"] == [123] and data["used_mib"] == 123 and data["exclusive"]
    with pytest.raises(ValueError, match="UUID"):
        collect("MX-bad", read=read)
    for bad in ("", "0 N/A worker", "1 100 worker 10 MiB"):
        with pytest.raises(ValueError):
            collect(read=lambda *a: read(*a).replace("0 123 python worker 100 MiB", bad))
    idle = collect(read=lambda *a: read(*a).replace("0 123 python worker 100 MiB", "No running processes found"))
    assert idle["pids"] == []


def test_shared_external_only():
    def shared(*args):
        if not args:
            return "| 002 0 0 50% | 4/32000 MiB | 10% |"
        return read(*args).replace("Disabled", "Enable")

    assert collect(read=shared, external=True)["shared"]
    with pytest.raises(ValueError, match="sGPU"):
        collect(read=shared)


def test_c550_supported(monkeypatch):
    import os
    monkeypatch.setenv("ENGINE_METAX_EXCLUSIVE", "1")
    monkeypatch.setattr(os, "getpgid", lambda pid: 7, raising=False)

    def read_c550(*args):
        return read(*args).replace("C500", "C550")

    data = collect("MX-" + ID, read=read_c550)
    assert data["uuid"] == "MX-" + ID and data["used_mib"] == 123 and data["exclusive"]

    def shared_c550(*args):
        if not args:
            return "| 002 0 0 50% | 4/32000 MiB | 10% |"
        return read_c550(*args).replace("Disabled", "Enable")

    assert collect(read=shared_c550, external=True)["shared"]

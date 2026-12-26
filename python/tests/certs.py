"""Certificates for tests, made with the openssl command (OpenSSL or macOS's LibreSSL): the standard library makes none."""

from __future__ import annotations

import os
import subprocess
import time
from typing import Any, Optional

from raft_kv.tls import TLS


class Certs:
    """Files in one directory: CAs, and certificates they sign."""

    def __init__(self, root: str) -> None:
        self.root = root
        self.serial = 0x1000
        os.makedirs(root, exist_ok=True)
        self.ca()

    def path(self, name: str) -> str:
        return os.path.join(self.root, name)

    def _openssl(self, *args: str) -> None:
        subprocess.run(["openssl", *args], cwd=self.root, check=True, capture_output=True)

    def _config(self, name: str, *lines: str) -> str:
        with open(self.path(name), "w", encoding="utf-8", errors="surrogateescape") as f:
            f.write("[req]\ndistinguished_name=dn\n[dn]\n[ext]\n" + "\n".join(lines) + "\n")
        return name

    def _key(self, name: str) -> str:
        self._openssl("ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", f"{name}.key")
        return f"{name}.key"

    def _dated(self, c: str, name: str, begins: float, ends: float, *by: str) -> None:
        """Sign name.csr with these dates: x509 takes none in the past in any way that all of them know."""
        with open(self.path(c), "a") as f:
            f.write("[ca]\ndefault_ca=d\n[d]\ndatabase=index\nserial=serial\nnew_certs_dir=.\ndefault_md=sha256\npolicy=p\n[p]\ncommonName=supplied\n")
        for file, text in (("index", ""), ("serial", f"{self.serial:04X}\n")):
            with open(self.path(file), "w") as f:
                f.write(text)
        at = [time.strftime("%y%m%d%H%M%SZ", time.gmtime(t)) for t in (begins, ends)]
        self._openssl("ca", "-batch", "-notext", "-config", c, "-in", f"{name}.csr", *by, "-startdate", at[0], "-enddate", at[1], "-extensions", "ext",
                      "-out", f"{name}.pem")

    def dated_ca(self, name: str, begins: float, ends: float, ca: Optional[str] = None) -> str:
        """A CA with these dates, signed by itself or by another."""
        self.serial += 1
        c = self._config(f"{name}.cnf", "basicConstraints=critical,CA:TRUE", "keyUsage=critical,keyCertSign", "subjectKeyIdentifier=hash")
        self._openssl("req", "-new", "-key", self._key(name), "-subj", f"/CN={name}", "-config", c, "-out", f"{name}.csr")
        self._dated(c, name, begins, ends, *(("-selfsign", "-keyfile", f"{name}.key") if ca is None else ("-cert", f"{ca}.pem", "-keyfile", f"{ca}.key")))
        return self.path(f"{name}.pem")

    def ca(self, name: str = "ca") -> str:
        c = self._config(f"{name}.cnf", "basicConstraints=critical,CA:TRUE", "keyUsage=critical,keyCertSign", "subjectKeyIdentifier=hash")
        self._openssl("req", "-x509", "-new", "-sha256", "-key", self._key(name), "-subj", f"/CN={name}", "-days", "30", "-config", c,
                      "-extensions", "ext", "-out", f"{name}.pem")
        return self.path(f"{name}.pem")

    def sign(self, name: str, *uris: str, ca: str = "ca", over: bool = False, extra: tuple[str, ...] = (),
             dates: Optional[tuple[float, float]] = None) -> tuple[str, str]:
        """A certificate with these URIs, and its key: files called `name`. over: it expired. dates: when it begins and ends."""
        self.serial += 1
        san = [f"subjectAltName={','.join('URI:' + u for u in uris)}"] if uris else []
        c = self._config(f"{name}.cnf", "basicConstraints=CA:FALSE", *san, *extra)
        self._openssl("req", "-new", "-key", self._key(name), "-subj", f"/CN={name}", "-config", c, "-out", f"{name}.csr")
        if over:
            dates = 1577836800, 1577923200  # the first day of 2020
        if dates is None:
            self._openssl("x509", "-req", "-sha256", "-in", f"{name}.csr", "-CA", f"{ca}.pem", "-CAkey", f"{ca}.key", "-set_serial",
                          hex(self.serial), "-days", "30", "-extfile", c, "-extensions", "ext", "-out", f"{name}.pem")
        else:
            self._dated(c, name, *dates, "-cert", f"{ca}.pem", "-keyfile", f"{ca}.key")
        return self.path(f"{name}.pem"), self.path(f"{name}.key")

    def tls(self, who: str, ca: str = "ca", **kw: Any) -> TLS:
        """The files for "server/2" or "client/billing", signed the first time they are asked for."""
        name = who.replace("/", "-") + ("" if ca == "ca" else f"-by-{ca}")
        if not os.path.exists(self.path(f"{name}.pem")):
            self.sign(name, f"raft://{who}", ca=ca)
        trust: Optional[str] = kw.pop("trust", None)
        return TLS(cert=self.path(f"{name}.pem"), key=self.path(f"{name}.key"), ca=trust or self.path("ca.pem"), **kw)

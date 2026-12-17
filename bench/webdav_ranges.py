#!/usr/bin/env python3
"""Compare sparse reads of one file over WebDAV/HTTP and over XRootD.

Decides how a WebDAV origin in ixcache should serve a vector read. For every
target it runs, against the origin directly (no cache involved):

  check  do all methods return the same bytes, and how many ranges does the
         server accept in one GET? (--check counts, --check-size per range)
  time   latency of one vector read (--ranges counts, --range-size per range):
           multi    one GET with all ranges (multipart/byteranges)
           par-N    one GET per range, over N keep-alive connections
           root     one kXR_readv through the XRootD Python bindings
           root-reads-N  one kXR_read per range, N in flight on one connection
           root-conns-N  one kXR_read per range, over N connections

Every timed read uses new random offsets, so one method does not warm the
origin's caches for the next, and the order of the methods rotates. Files stay
open between reads, as ixcache would keep them: the redirect target (a dCache
pool) and its connections are reused, and looked up again only when they fail.

Credentials come from X509_USER_PROXY, CA certificates from X509_CERT_DIR.
Results are "WEBDAV {json}" lines on stdout, then a summary. Exit status: 0 if
every target could be read and all data agreed, else 1.
"""

import argparse
import hashlib
import http.client
import json
import os
import random
import re
import ssl
import statistics
import sys
import threading
import time
import urllib.parse

try:
    from XRootD import client as xrd
    from XRootD.client.flags import OpenFlags
except ImportError:
    xrd = None

AGLT2 = "/atlasdatadisk/rucio/mc20_13TeV/c5/4c/DAOD_PHYS.49688267._000087.pool.root.1"
# Ordinary production files: replace them when Rucio has deleted them.
DEFAULT_TARGETS = [
    # dCache, with both protocols, 3.6 GB
    f"davs://webdav.aglt2.org:2880{AGLT2},root://xrootd.aglt2.org:1094/{AGLT2}",
    # StoRM WebDAV, which has no root:// door, 41 MB
    "davs://grid03.ge.infn.it:8443/webdav/atlasdatadisk/rucio/mc20_13TeV/00/00/"
    "log.53852307._025905.job.log.tgz.1",
]
MAX_REDIRECTS = 5
REDIRECTS = (301, 302, 303, 307, 308)
NETWORK_ERRORS = (OSError, http.client.HTTPException)


class ReadError(Exception):
    pass


class HttpStatus(ReadError):
    def __init__(self, status, reason, url):
        super().__init__(f"HTTP {status} {reason} from {urllib.parse.urlsplit(url).netloc}")
        self.status = status


def emit(**obj):
    print("WEBDAV " + json.dumps(obj, separators=(",", ":")), flush=True)


def log(msg):
    print(time.strftime("%H:%M:%S ") + msg, file=sys.stderr, flush=True)


def tls_context():
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    cadir = os.environ.get("X509_CERT_DIR", "/etc/grid-security/certificates")
    if os.path.isdir(cadir):
        ctx.load_verify_locations(capath=cadir)
    ctx.load_default_certs()
    proxy = os.environ.get("X509_USER_PROXY")
    if proxy:
        ctx.load_cert_chain(proxy)
        ctx.post_handshake_auth = True
    else:
        log("X509_USER_PROXY is not set: only public files can be read")
    return ctx


def parallel(slots, fn, items, one_each=False):
    """Runs fn(slot, item) for all items, with one thread for each of the slots."""
    results, errors = [None] * len(items), []
    todo = iter(range(len(items)))
    lock = threading.Lock()

    def worker(slot):
        while not errors:
            with lock:
                i = next(todo, None)
            if i is None:
                return
            try:
                results[i] = fn(slot, items[i])
            except Exception as e:
                errors.append(e)
            if one_each:
                return

    threads = [threading.Thread(target=worker, args=(s,), daemon=True)
               for s in range(min(slots, len(items)))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if errors:
        raise errors[0]
    return results


# ------------------------------------------------------------------------ HTTP

def parse_content_range(value):
    m = re.match(r"\s*bytes\s+(\d+)-(\d+)/(\d+|\*)", value or "", re.I)
    if not m:
        raise ReadError(f"bad Content-Range: {value!r}")
    return int(m[1]), int(m[2]) + 1, None if m[3] == "*" else int(m[3])


def parse_multipart(body, content_type):
    """Returns [(start, data)] of a multipart/byteranges body."""
    m = re.search(r'boundary="?([^";]+)"?', content_type, re.I)
    if not m:
        raise ReadError("multipart reply without a boundary")
    delim = b"--" + m[1].strip().encode()
    parts = []
    pos = body.find(delim)
    while pos >= 0:
        pos += len(delim)
        if body[pos:pos + 2] == b"--":
            return parts
        gap = re.compile(rb"\r?\n\r?\n").search(body, pos)  # EOS ends header lines with a bare LF
        if not gap:
            break
        headers = body[pos:gap.start()].decode("latin-1")
        cr = re.search(r"^content-range:(.*)$", headers, re.I | re.M)
        start, stop, _ = parse_content_range(cr[1] if cr else None)
        data = body[gap.end():gap.end() + stop - start]
        if len(data) != stop - start:
            break
        parts.append((start, data))
        # Skip the data: it may contain the delimiter.
        pos = body.find(delim, gap.end() + stop - start)
    raise ReadError(f"truncated multipart reply after {len(parts)} parts")


def pick(parts, ranges):
    """The requested ranges out of parts, which servers may merge or reorder."""
    parts = sorted(parts, key=lambda p: p[0])
    out, i = [], 0
    for off, n in ranges:  # ascending
        while i < len(parts) and parts[i][0] + len(parts[i][1]) < off + n:
            i += 1
        if i == len(parts) or parts[i][0] > off:
            raise ReadError(f"reply lacks range {off}-{off + n - 1} ({len(parts)} parts for {len(ranges)} ranges)")
        rel = off - parts[i][0]
        out.append(parts[i][1][rel:rel + n])
    return out


class HttpFile:
    """One open file: its redirect target and keep-alive connections to it."""

    def __init__(self, url, conns, ctx, timeout):
        self.url = re.sub(r"^dav(s?)://", r"http\1://", url)
        self.ctx = ctx
        self.timeout = timeout
        self.lock = threading.Lock()
        self.slots = [None] * conns  # (target, connection), each used by one thread at a time
        self.lookups = self.reconnects = self.redirects = 0
        self.last_parts = self.last_body = 0
        t0 = time.perf_counter()
        self.target, conn = self._resolve()
        self.open_s = time.perf_counter() - t0
        self.slots[0] = (self.target, conn)
        # A busy cache has its connections up already: do not time handshakes.
        parallel(conns, lambda slot, _: self._conn(slot), list(range(conns)), one_each=True)

    def _connect(self, url):
        u = urllib.parse.urlsplit(url)
        if u.scheme == "https":
            return http.client.HTTPSConnection(u.hostname, u.port, timeout=self.timeout, context=self.ctx)
        if u.scheme == "http":
            return http.client.HTTPConnection(u.hostname, u.port, timeout=self.timeout)
        raise ReadError(f"unsupported scheme in {u.scheme}://{u.netloc}")

    @staticmethod
    def _request(conn, url, spec):
        u = urllib.parse.urlsplit(url)
        conn.request("GET", (u.path or "/") + (f"?{u.query}" if u.query else ""),
                     headers={"Range": f"bytes={spec}", "Accept-Encoding": "identity",
                              "User-Agent": "ixbench"})
        return conn.getresponse()

    def _resolve(self):
        """Follows redirects; returns the final URL and a connection to it."""
        self.lookups += 1
        url = self.url
        for hop in range(MAX_REDIRECTS + 1):
            conn = self._connect(url)
            try:
                r = self._request(conn, url, "0-0")
                if r.status in REDIRECTS:
                    url = urllib.parse.urljoin(url, r.getheader("Location", ""))
                    conn.close()
                    continue
                if r.status == 200:
                    raise ReadError("server ignores Range (HTTP 200)")
                if r.status != 206:
                    raise HttpStatus(r.status, r.reason, url)
                self.size = parse_content_range(r.getheader("Content-Range"))[2]
                if self.size is None:
                    raise ReadError("server does not report the file size")
                r.read()
                self.redirects = hop
                return url, conn
            except BaseException:
                conn.close()
                raise
        raise ReadError("too many redirects")

    def _conn(self, slot):
        target = self.target
        have = self.slots[slot]
        if have and have[0] == target:
            return target, have[1]
        self._drop(slot)
        conn = self._connect(target)
        conn.connect()
        self.slots[slot] = (target, conn)
        return target, conn

    def _drop(self, slot):
        if self.slots[slot]:
            self.slots[slot][1].close()
            self.slots[slot] = None

    def _get(self, slot, spec, limit):
        """One ranged GET; returns (content type, content range, body)."""
        for attempt in (1, 2, 3):
            target = self.target
            try:
                target, conn = self._conn(slot)
                r = self._request(conn, target, spec)
                if r.status == 200:
                    raise ReadError("server ignores Range (HTTP 200)")
                if r.status != 206:
                    raise HttpStatus(r.status, r.reason, target)
                body = r.read(limit + 1)
                if len(body) > limit:
                    raise ReadError(f"reply is larger than the {limit} bytes expected")
                if r.length:  # read(n) does not complain about a short body
                    raise http.client.IncompleteRead(body, r.length)
                if r.will_close:
                    self._drop(slot)
                elif not r.isclosed():
                    r.read()  # the end of a chunked body
                return r.getheader("Content-Type", ""), r.getheader("Content-Range"), body
            except NETWORK_ERRORS:
                self._drop(slot)
                with self.lock:
                    self.reconnects += 1
                if attempt == 3:
                    raise
                if attempt == 2:
                    self._lookup_again(slot, target)
            except HttpStatus as e:
                self._drop(slot)
                # A redirect target expires; the door itself would answer the same again.
                if attempt == 3 or not self.redirects or e.status in (400, 413, 416, 431):
                    raise
                self._lookup_again(slot, target)
            except BaseException:
                self._drop(slot)
                raise

    def _lookup_again(self, slot, failed):
        with self.lock:
            if self.target == failed:
                # Keep the connection: dCache ends the transfer, and with it the
                # validity of the target, when its last connection closes.
                self.target, conn = self._resolve()
                self.slots[slot] = (self.target, conn)

    def read_multi(self, ranges):
        spec = ",".join(f"{o}-{o + n - 1}" for o, n in ranges)
        limit = sum(n for _, n in ranges) + 1024 * len(ranges) + 65536
        ctype, crange, body = self._get(0, spec, limit)
        if ctype.lower().startswith("multipart/"):
            parts = parse_multipart(body, ctype)
        else:
            parts = [(parse_content_range(crange)[0], body)]
        self.last_parts, self.last_body = len(parts), len(body)
        return pick(parts, ranges)

    def read_parallel(self, ranges):
        def one(slot, r):
            ctype, crange, body = self._get(slot, f"{r[0]}-{r[0] + r[1] - 1}", r[1] + 65536)
            return pick([(parse_content_range(crange)[0], body)], [r])[0]
        return parallel(len(self.slots), one, ranges)

    def close(self):
        for s in range(len(self.slots)):
            self._drop(s)


# ---------------------------------------------------------------------- XRootD

def open_sockets(port):
    """This process's established TCP connections to a remote port; None if unknown."""
    try:
        own = set()
        for fd in os.listdir("/proc/self/fd"):
            try:
                own.add(os.readlink(f"/proc/self/fd/{fd}"))
            except OSError:
                pass  # closed meanwhile
        n = 0
        for table in ("/proc/self/net/tcp", "/proc/self/net/tcp6"):
            if os.path.exists(table):
                with open(table) as f:
                    for line in list(f)[1:]:
                        c = line.split()
                        n += c[3] == "01" and int(c[2].rpartition(":")[2], 16) == port \
                            and f"socket:[{c[9]}]" in own
        return n
    except OSError:
        return None


class RootFile:
    """One file, opened once, or conns times over separate connections."""

    def __init__(self, url, timeout, depth=1, conns=0):
        self.timeout = timeout
        self.depth = conns or depth  # single reads in flight
        self.files = [xrd.File() for _ in range(conns or 1)]
        # XrdCl shares a connection between files unless the user names differ.
        urls = [re.sub(r"^(roots?://)(?:[^/@]*@)?", rf"\1ixb{i:03}@", url) for i in range(conns)] or [url]
        t0 = time.perf_counter()
        try:
            parallel(len(urls), lambda _, i: self._ok(self.files[i].open(urls[i], OpenFlags.READ, timeout=timeout)),
                     list(range(len(urls))))
            self.size = self._ok(self.files[0].stat(timeout=timeout)).size
        except BaseException:
            self.close()
            raise
        self.open_s = time.perf_counter() - t0
        self.server = self.files[0].get_property("DataServer") or ""
        port = self.server.rpartition(":")[2]
        self.sockets = open_sockets(int(port)) if port.isdigit() else None

    @staticmethod
    def _ok(reply):
        status, value = reply
        if not status.ok:
            raise ReadError(status.message.strip())
        return value

    def read_vector(self, ranges):
        info = self._ok(self.files[0].vector_read(chunks=ranges, timeout=self.timeout))
        out = [bytes(c.buffer) for c in info.chunks]
        if [len(b) for b in out] != [n for _, n in ranges]:
            raise ReadError("short vector read")
        return out

    def read_parallel(self, ranges):
        def one(slot, r):
            data = self._ok(self.files[slot % len(self.files)].read(r[0], r[1], timeout=self.timeout))
            if len(data) != r[1]:
                raise ReadError("short read")
            return data
        return parallel(self.depth, one, ranges)

    def close(self):
        for f in self.files:
            if f.is_open():
                f.close(timeout=self.timeout)


# ------------------------------------------------------------------------ runs

def random_ranges(rng, size, count, length):
    """count distinct aligned ranges in ascending order, or None if the file is too small."""
    blocks = size // length
    if blocks < count:
        return None
    return [(b * length, length) for b in sorted(rng.sample(range(blocks), count))]


def digest(bufs):
    h = hashlib.sha256()
    for b in bufs:
        h.update(b)
    return h.hexdigest()


def attempt(fn, *args):
    try:
        return fn(*args), None
    except (ReadError,) + NETWORK_ERRORS as e:
        return None, f"{type(e).__name__}: {e}"[:300]


def run_target(spec, a, ctx, rng):
    """Returns (summary lines, ok)."""
    urls = spec.split(",")
    root = next((u for u in urls if u.startswith("root")), None)
    dav = next((u for u in urls if not u.startswith("root")), None)
    name = urllib.parse.urlsplit(dav or root).hostname
    lines, ok = [f"=== {name}"], True
    files, methods = [], {}  # methods: name -> (file, read function)

    def add(label, make, read):
        nonlocal ok
        f, err = attempt(make)
        if err:
            ok = False
            lines.append(f"{label}: cannot open: {err}")
            emit(type="open", target=name, method=label, err=err)
            return
        files.append(f)
        methods[label] = (f, getattr(f, read))
        emit(type="open", target=name, method=label, size=f.size, open_ms=round(f.open_s * 1e3, 1),
             **({"redirects": f.redirects} if isinstance(f, HttpFile) else
                {"server": f.server, "sockets": f.sockets}))
        if label.startswith("root-conns-") and f.sockets is not None and f.sockets < f.depth:
            lines.append(f"{label}: WARNING: only {f.sockets} connections to {f.server}")

    try:
        if dav:
            add("multi", lambda: HttpFile(dav, 1, ctx, a.timeout), "read_multi")
            for n in a.parallel:
                add(f"par-{n}", lambda: HttpFile(dav, n, ctx, a.timeout), "read_parallel")
        if not root:
            lines.append("root: no root:// URL for this target")
        elif xrd is None:
            ok = False
            lines.append("root: skipped, the XRootD Python bindings are not installed")
        else:
            add("root", lambda: RootFile(root, a.timeout), "read_vector")
            for n in a.root_parallel:
                add(f"root-reads-{n}", lambda: RootFile(root, a.timeout, depth=n), "read_parallel")
                add(f"root-conns-{n}", lambda: RootFile(root, a.timeout, conns=n), "read_parallel")
        if not methods:
            return lines, False

        sizes = {f.size for f in files}
        if len(sizes) != 1:
            return lines + [f"FAILED: methods disagree on the file size: {sorted(sizes)}"], False
        size = sizes.pop()
        lines.append(f"file size {size / 1e6:.1f} MB; open: " + ", ".join(
            f"{m} {f.open_s * 1e3:.0f} ms" for m, (f, _) in methods.items()))

        lines.append(f"\ncheck, {a.check_size} B per range")
        uniform = True
        refused = []  # range counts that multi could not read
        for count in a.check:
            ranges = random_ranges(rng, size, count, a.check_size)
            if not ranges:
                lines.append(f"  {count:5} ranges: file too small")
                continue
            digests, notes = {}, []
            for m, (f, read) in methods.items():
                bufs, err = attempt(read, ranges)
                if err:
                    if m == "multi":  # refusing many ranges is a result, not a failure
                        refused.append(count)
                    else:
                        ok = False
                    notes.append(f"{m} FAILED ({err})")
                    emit(type="check", target=name, method=m, ranges=count, err=err)
                    continue
                digests[m] = digest(bufs)
                uniform = uniform and len(set(b"".join(bufs))) == 1
                extra = {"parts": f.last_parts, "body": f.last_body} if m == "multi" else {}
                emit(type="check", target=name, method=m, ranges=count, sha256=digests[m], **extra)
                if m == "multi":
                    notes.append(f"multi ok ({f.last_parts} parts)")
            same = len(set(digests.values())) == 1
            if len(digests) > 1 and not same:
                ok = False
                notes.append("DATA DIFFERS: " + ", ".join(f"{m}={d[:8]}" for m, d in digests.items()))
            elif len(digests) > 1:
                notes.append(f"data identical in {', '.join(digests)}")
            lines.append(f"  {count:5} ranges: " + "; ".join(notes))
        if uniform:
            lines.append("  note: every byte read was the same, so this file cannot reveal misplaced data")

        times = {}
        for count in a.ranges:
            for i in range(a.repeats):
                order = list(methods)
                k = i % len(order)
                for m in order[k:] + order[:k]:
                    ranges = random_ranges(rng, size, count, a.range_size)
                    if not ranges:
                        continue
                    f, read = methods[m]
                    t0 = time.perf_counter()
                    _, err = attempt(read, ranges)
                    dt = time.perf_counter() - t0
                    times.setdefault((count, m), []).append(None if err else dt)
                    emit(type="time", target=name, method=m, ranges=count, range_size=a.range_size,
                         iter=i, ms=round(dt * 1e3, 2), **({"err": err} if err else {}))

        lines.append(f"\ntime of one vector read, {a.range_size} B per range, {a.repeats} repeats (ms)")
        lines.append("  1st/2nd half: medians of the earlier and later repeats; a falling time suggests "
                     "that the origin was caching the file")
        lines.append(f"  {'ranges':>6} {'method':14} {'median':>9} {'1st half':>9} {'2nd half':>9} {'min':>9} "
                     f"{'max':>9} {'MB/s':>8} {'vs root':>8} {'failed':>7}")
        for count in a.ranges:
            if not any(c == count for c, _ in times):
                lines.append(f"  {count:6} file too small")
                continue
            if count * a.range_size > size / 2:
                lines.append(f"  {count:6} note: covers over half of the file, so not a sparse read")
            good = {m: [t for t in times[(count, m)] if t is not None] for m in methods}
            base = statistics.median(good["root"]) if good.get("root") else None
            for m, ts in good.items():
                failed = len(times[(count, m)]) - len(ts)
                if failed and not (m == "multi" and refused and count >= min(refused)):
                    ok = False
                if not ts:
                    lines.append(f"  {count:6} {m:14}" + f" {'-':>9}" * 5 + f" {'-':>8} {'-':>8} {failed:7}")
                    continue
                med = statistics.median(ts)
                rel = f"{med / base:.2f}x" if base else "-"
                half = (len(ts) + 1) // 2
                early, late = statistics.median(ts[:half]), statistics.median(ts[-half:])
                lines.append(f"  {count:6} {m:14} {med * 1e3:9.1f} {early * 1e3:9.1f} {late * 1e3:9.1f} "
                             f"{min(ts) * 1e3:9.1f} {max(ts) * 1e3:9.1f} "
                             f"{count * a.range_size / med / 1e6:8.1f} {rel:>8} {failed:7}")
        for m, (f, _) in methods.items():
            if isinstance(f, HttpFile) and (f.reconnects or f.lookups > 1):
                lines.append(f"  {m}: {f.reconnects} broken connections, redirect looked up {f.lookups} times")
        return lines, ok
    finally:
        for f in files:
            f.close()


def int_list(lo, hi):
    def parse(s):
        values = [int(x) for x in s.split(",") if x.strip()]
        if not values or any(not lo <= v <= hi for v in values):
            raise argparse.ArgumentTypeError(f"expected comma-separated numbers from {lo} to {hi}")
        return values
    return parse


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--target", action="append", metavar="URL[,URL]",
                   help="file to read, as a davs:// URL, a root:// URL or both, repeatable (default: one dCache and one StoRM file)")
    # 1024 elements is the kXR_readv limit.
    p.add_argument("--ranges", type=int_list(1, 1024), default=[1, 16, 64, 256], help="ranges per timed read")
    p.add_argument("--range-size", type=int, default=65536, help="bytes per timed range (ixcache block size)")
    p.add_argument("--parallel", type=int_list(1, 256), default=[8, 32], help="connection counts for par-N")
    p.add_argument("--root-parallel", type=int_list(1, 256), default=[32],
                   help="reads in flight for root-reads-N and connections for root-conns-N")
    p.add_argument("--repeats", type=int, default=20)
    p.add_argument("--check", type=int_list(1, 1024), default=[2, 16, 64, 256, 1024], help="ranges per check")
    p.add_argument("--check-size", type=int, default=4096)
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--timeout", type=int, default=60, help="seconds without progress before a read fails")
    a = p.parse_args()
    if min(a.range_size, a.check_size, a.repeats, a.timeout) < 1:
        p.error("sizes, --repeats and --timeout must be positive")

    ctx, rng = tls_context(), random.Random(a.seed)
    summary, all_ok = [], True
    for t in a.target or DEFAULT_TARGETS:
        log(f"reading {t}")
        lines, ok = run_target(t, a, ctx, rng)
        summary += lines + [""]
        all_ok = all_ok and ok
    print("\n" + "\n".join(summary) + ("all targets ok" if all_ok else "SOME TARGETS FAILED, see above"), flush=True)
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())

"""Uji Beban: web app berbasis Grafana k6 yang dijalankan hanya dari GitHub Actions."""
import os, sys, csv, json, time, socket, ipaddress, threading, subprocess, zipfile, secrets, html, re, signal, math, shutil
from array import array
from urllib.parse import urlparse
from datetime import datetime
import requests, psutil
from flask import Flask, request, jsonify, session, send_file, redirect, Response

BASE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(BASE, "results")
os.makedirs(OUT, exist_ok=True)
PORT = int(os.getenv("PORT") or 8080)
PASSWORD = os.getenv("APP_PASSWORD") or ""
GEMINI_KEY = os.getenv("GEMINI_API_KEY") or ""
GEMINI_MODELS = [m for m in [os.getenv("GEMINI_MODEL"), "gemini-3.8-flash", "gemini-3.5-flash-lite", "gemini-3.6-flash"] if m]
IDLE_MIN = float(os.getenv("IDLE_MINUTES") or 15)
MAX_UPTIME_MIN = float(os.getenv("MAX_UPTIME_MINUTES") or 320)
MAX_USERS = int(os.getenv("MAX_USERS") or 2000)
MAX_SECONDS = int(os.getenv("MAX_SECONDS") or 1800)

app = Flask(__name__)
app.secret_key = secrets.token_hex(16)
START = time.time()
S = {"state": "idle", "proc": None, "last": time.time(), "cfg": None, "dir": None, "msg": "",
     "res": [], "stop_reason": None, "verdict": None, "ai_used": False, "t0": time.time()}


# ---------- util ----------
def num(x, d=0.0):
    try:
        return float(x)
    except Exception:
        return d


def pct(d, q):
    return d[min(len(d) - 1, int(len(d) * q / 100))] if d else 0.0


class Collector:
    """Menyerap keluaran JSON k6 (--out json) secara streaming dan merangkumnya per detik."""

    def __init__(self, users, ramp):
        self.lock = threading.Lock()
        self.users, self.ramp = users, max(1, ramp)
        self.t0, self.maxsec = None, 0
        self.bins, self.done = {}, {}
        self.n = self.f = 0
        self.sum_d = 0.0
        self.all = array("d")
        self.eps, self.fails = {}, {}

    def planned(self, s):
        return int(min(self.users, round(self.users * s / self.ramp)))

    def ingest(self, line):
        if '"http_req_failed"' not in line and '"http_req_duration"' not in line:
            return
        try:
            j = json.loads(line)
            if j.get("type") != "Point" or j.get("metric") not in ("http_req_failed", "http_req_duration"):
                return
            is_f = j["metric"] == "http_req_failed"
            dt = j["data"]
            ts, v, tg = dt["time"], float(dt["value"]), (dt.get("tags") or {})
            sec = int(ts[11:13]) * 3600 + int(ts[14:16]) * 60 + int(ts[17:19])
        except Exception:
            return
        with self.lock:
            if self.t0 is None:
                self.t0 = sec
            s = (sec - self.t0) % 86400
            self.maxsec = max(self.maxsec, s)
            b = {"n": 0, "f": 0, "d": []} if s in self.done else self.bins.setdefault(s, {"n": 0, "f": 0, "d": []})
            name = tg.get("name") or "/"
            e = self.eps.setdefault(name, {"n": 0, "f": 0, "d": array("d")})
            if is_f:
                b["n"] += 1; e["n"] += 1; self.n += 1
                if v >= 1:
                    b["f"] += 1; e["f"] += 1; self.f += 1
                    st = str(tg.get("status", "0"))
                    why = f"HTTP {st}" if st not in ("0", "") else "Koneksi gagal: " + str(tg.get("error", ""))[:100]
                    key = (tg.get("method", ""), name, why)
                    self.fails[key] = self.fails.get(key, 0) + 1
            else:
                b["d"].append(v); e["d"].append(v); self.all.append(v); self.sum_d += v

    def _sum(self, s, b):
        d = sorted(b["d"])
        return {"t": s, "users": self.planned(s), "rps": float(b["n"]), "p50": pct(d, 50), "p95": pct(d, 95),
                "p99": pct(d, 99), "avg": sum(d) / len(d) if d else 0.0, "max": d[-1] if d else 0.0}

    def hist(self, final=False):
        with self.lock:
            cut = self.maxsec if final else self.maxsec - 2
            for k in [k for k in self.bins if k <= cut]:
                self.done[k] = self._sum(k, self.bins.pop(k))
            rest = [k for k in sorted(self.bins) if final or k < self.maxsec]
            return [self.done[k] for k in sorted(self.done)] + [self._sum(k, self.bins[k]) for k in rest]

    def agg(self, final=False):
        with self.lock:
            n, f = self.n, self.f
            if not n:
                return None
            if final:
                d = sorted(self.all)
                return {"reqs": n, "fails": f, "fail_pct": 100 * f / n, "rps": n / (self.maxsec + 1), "p50": pct(d, 50),
                        "p95": pct(d, 95), "p99": pct(d, 99), "avg": self.sum_d / len(d) if d else 0.0, "max": d[-1] if d else 0.0}
            last = [self.done[k] for k in sorted(self.done)[-3:]]
            m = lambda key: sum(x[key] for x in last) / len(last) if last else 0.0
            return {"reqs": n, "fails": f, "fail_pct": 100 * f / n, "rps": m("rps"), "p50": m("p50"), "p95": m("p95"),
                    "p99": m("p99"), "avg": m("avg"), "max": max((x["max"] for x in last), default=0.0)}

    def endpoints(self):
        span, out = self.maxsec + 1, []
        with self.lock:
            for name, e in self.eps.items():
                d = sorted(e["d"])
                out.append({"name": name, "reqs": e["n"], "fails": e["f"], "avg": sum(d) / len(d) if d else 0.0,
                            "p50": pct(d, 50), "p95": pct(d, 95), "p99": pct(d, 99), "max": d[-1] if d else 0.0, "rps": e["n"] / span})
        return sorted(out, key=lambda x: -x["reqs"])

    def failures(self):
        with self.lock:
            return sorted(({"method": k[0], "name": k[1], "error": k[2], "count": c} for k, c in self.fails.items()),
                          key=lambda x: -x["count"])


def tail_json(path, col, stop):
    """Membaca k6.json yang sedang ditulis k6, baris demi baris."""
    while not os.path.exists(path):
        if stop.is_set():
            return
        time.sleep(0.3)
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        while True:
            pos = f.tell()
            line = f.readline()
            if line.endswith("\n"):
                col.ingest(line)
                continue
            if stop.is_set():
                if line:
                    col.ingest(line)
                break
            if line:
                f.seek(pos)
            time.sleep(0.2)


def check_target(url):
    u = urlparse(url)
    if u.scheme not in ("http", "https") or not u.hostname:
        raise ValueError("Alamat harus diawali http:// atau https://")
    try:
        infos = socket.getaddrinfo(u.hostname, u.port or (443 if u.scheme == "https" else 80))
    except socket.gaierror:
        raise ValueError("Host tidak ditemukan (DNS gagal).")
    for i in infos:
        ip = ipaddress.ip_address(i[4][0])
        if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved or ip.is_multicast:
            raise ValueError("Alamat IP privat/lokal tidak diizinkan.")
    return u


def preflight(base, path, headers):
    try:
        r = requests.get(base + path, headers=headers, timeout=20)
        h = {k.lower(): v for k, v in r.headers.items()}
        keys = ["server", "via", "cache-control", "content-encoding", "x-cache", "cf-cache-status", "cf-ray", "age",
                "etag", "expires", "x-powered-by", "content-type", "alt-svc"]
        return {"status": r.status_code, "ttfb_ms": round(r.elapsed.total_seconds() * 1000),
                "size_kb": round(len(r.content) / 1024, 1), "redirects": len(r.history),
                "headers": {k: h[k][:120] for k in keys if k in h}}
    except Exception as e:
        return {"error": str(e)[:200], "headers": {}}


# ---------- analisis ----------
def knee(hist):
    pts = [h for h in hist if h["users"] > 0]
    if len(pts) < 6:
        return None
    peak = max(pts, key=lambda h: h["rps"])
    first = next(h for h in pts if h["rps"] >= 0.95 * peak["rps"])
    mu = max(h["users"] for h in pts)
    return {"peak_rps": peak["rps"], "users_at_peak": first["users"], "max_users": mu,
            "saturated": first["users"] < 0.8 * mu}


def rule_recs(cfg, sm):
    a, g, k, pre = sm["agg"], sm["gen"], sm["knee"], sm["pre"]
    h = pre.get("headers", {})
    fx, hw, sw = [], [], []
    errs = " ".join(f["error"] for f in sm["failures"]).lower()
    if g["cpu_max"] >= 90:
        fx.append(f"CPU generator beban (runner GitHub) mencapai {g['cpu_max']:.0f}%. RPS dan latensi bisa terpotong; anggap hasil sebagai batas bawah atau kurangi jumlah user.")
    if a["fail_pct"] >= 1:
        fx.append(f"{a['fail_pct']:.1f}% request gagal ({a['fails']:.0f} dari {a['reqs']:.0f}).")
    if a["p95"] >= 3000:
        fx.append(f"Latensi p95 {a['p95']:.0f} ms: pengguna akan merasakan situs sangat lambat pada beban ini.")
    elif a["p95"] >= 1000:
        fx.append(f"Latensi p95 {a['p95']:.0f} ms: di atas ambang nyaman (±1 detik).")
    if k and k["saturated"]:
        fx.append(f"Throughput mendatar di ±{k['peak_rps']:.0f} RPS sejak ±{k['users_at_peak']} user (uji sampai {k['max_users']} user). Itu indikasi titik jenuh.")
        hw.append("Saat tes berikutnya, pantau `top`/`htop` di server target. CPU >80%: tambah vCPU. RAM atau swap penuh: tambah RAM. CPU rendah tetapi lambat: bottleneck I/O atau database; pakai SSD/NVMe dan periksa koneksi database.")
    if a["p95"] >= 3000:
        hw.append("Latensi sangat tinggi: pertimbangkan naik satu tingkat spesifikasi (mis. 2 vCPU/2 GB ke 4 vCPU/8 GB) atau skala horizontal di belakang load balancer.")
    if "429" in errs:
        sw.append("Ada HTTP 429: rate limiting atau WAF aktif. Whitelist IP penguji saat tes, lalu ukur ulang.")
    if re.search(r"50[234]", errs):
        sw.append("Ada 502/503/504: upstream (PHP-FPM, gunicorn, Node) kewalahan atau timeout. Naikkan jumlah worker/pool, cek `proxy_read_timeout`, dan baca log error aplikasi.")
    if "timeout" in errs or "timed out" in errs:
        sw.append("Ada timeout: periksa query lambat, antrean worker penuh, atau batas timeout reverse proxy.")
    if "connection" in errs:
        sw.append("Ada error koneksi (refused/reset): cek `worker_connections`, `ulimit -n`, `net.core.somaxconn`, dan firewall.")
    if "content-encoding" not in h and "text/html" in h.get("content-type", ""):
        sw.append("Respons HTML tanpa kompresi: aktifkan gzip atau brotli (Nginx: `gzip on;`).")
    cc = h.get("cache-control", "")
    if not cc or any(x in cc for x in ("no-store", "no-cache", "max-age=0")):
        sw.append(f"Caching belum efektif (Cache-Control: {cc or 'tidak ada'}). Aktifkan page cache/micro-cache (`proxy_cache`/`fastcgi_cache`), header cache untuk aset statis, dan Redis/Memcached untuk query berulang.")
    if not any(x in h for x in ("cf-ray", "x-cache", "via", "age")):
        sw.append("Tidak terdeteksi CDN. Pasang CDN (mis. Cloudflare) untuk aset statis dan halaman yang aman di-cache.")
    if pre.get("ttfb_ms", 0) > 600 and a["p50"] > 600:
        sw.append(f"Respons lambat bahkan tanpa beban (request pertama {pre['ttfb_ms']} ms, median saat tes {a['p50']:.0f} ms): periksa index/query database dan profil kode aplikasi.")
    if not fx:
        fx.append("Tidak ada masalah menonjol pada beban ini. Naikkan jumlah user bertahap untuk mencari batas sebenarnya.")
    sec = lambda t, xs: f"## {t}\n" + "\n".join(f"- {x}" for x in xs) + "\n\n" if xs else ""
    return sec("Temuan", fx) + sec("Perangkat keras", hw) + sec("Perangkat lunak", sw)


def gemini(cfg, sm):
    hist = sm["hist"][:: max(1, len(sm["hist"]) // 30)]
    data = {"konfigurasi": {k: cfg[k] for k in ("users", "spawn", "duration", "method", "paths", "wait_min", "wait_max")},
            "spesifikasi_server_dari_user": cfg.get("spec") or "tidak diberikan",
            "ringkasan": sm["agg"], "per_endpoint": sm["endpoints"][:12], "kegagalan": sm["failures"][:12],
            "titik_jenuh": sm["knee"], "generator_beban": sm["gen"], "pengecekan_awal_target": sm["pre"],
            "riwayat_ringkas": hist}
    prompt = ("Kamu performance engineer/SRE senior. Analisis hasil uji beban (k6) berikut dan tulis laporan dalam Bahasa Indonesia, "
              "format Markdown sederhana: judul `##`/`###`, bullet `-` (maksimal 2 tingkat), tebal `**teks**`, dan blok kode berpagar. JANGAN pakai garis `---`, teks miring `*teks*`, atau tabel.\nBagian wajib: Ringkasan; Diagnosis bottleneck; Rekomendasi perangkat keras "
              "(CPU, RAM, disk, jaringan, dengan angka upgrade konkret bila spesifikasi diketahui); Rekomendasi perangkat lunak (cache web server, "
              "kompresi, keep-alive, worker/pool, database, CDN, kode aplikasi, dengan contoh konfigurasi singkat bila relevan); Langkah berikutnya "
              "berurutan prioritas; Tes lanjutan yang disarankan.\nAturan: bedakan jelas 'Fakta dari data' dan 'Dugaan'. Jangan menebak stack "
              "yang tidak terdeteksi. Jika CPU generator tinggi, sebut bahwa hasil mungkin terbatasi generator. Setiap rekomendasi sertakan alasan "
              "berbasis angka.\n\nDATA:\n" + json.dumps(data, ensure_ascii=False))
    errs = []
    for model in GEMINI_MODELS:
        try:
            r = requests.post(f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
                              headers={"x-goog-api-key": GEMINI_KEY, "Content-Type": "application/json"},
                              json={"contents": [{"parts": [{"text": prompt}]}], "generationConfig": {"temperature": 0.3}}, timeout=120)
            if r.status_code != 200:
                errs.append(f"{model}: HTTP {r.status_code} {r.text[:180]}")
                continue
            j = r.json()
            parts = j["candidates"][0]["content"]["parts"]
            text = "".join(p.get("text", "") for p in parts if not p.get("thought"))
            if text.strip():
                return text
            errs.append(f"{model}: respons kosong ({j['candidates'][0].get('finishReason')})")
        except Exception as ex:
            errs.append(f"{model}: {str(ex)[:180]}")
    raise RuntimeError(" | ".join(errs))


# ---------- laporan ----------
def md(t):
    out, stack, code, tbl = [], [], False, []

    def inl(s):
        s = re.sub(r"`([^`]+)`", r"<code>\1</code>", s)
        s = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", s)
        return re.sub(r"(?<![*\w])\*(?=\S)([^*]+?)(?<=\S)\*(?![*\w])", r"<i>\1</i>", s)

    def close_lists(to=-1):
        while stack and stack[-1][0] > to:
            out.append(f"</{stack.pop()[1]}>")

    def flush_tbl():
        nonlocal tbl
        rows = [[c.strip() for c in r.strip().strip("|").split("|")] for r in tbl
                if not re.match(r"^\s*\|?[\s:|-]+\|?\s*$", r)]
        if rows:
            body = "".join("<tr>" + "".join(f"<{'th' if i == 0 else 'td'}>{inl(html.escape(c))}</{'th' if i == 0 else 'td'}>" for c in r) + "</tr>"
                           for i, r in enumerate(rows))
            out.append(f"<div class=sc><table>{body}</table></div>")
        tbl = []

    for ln in t.splitlines():
        if ln.strip().startswith("```"):
            close_lists(); flush_tbl()
            out.append("</pre>" if code else "<pre>"); code = not code
            continue
        if code:
            out.append(html.escape(ln)); continue
        if ln.strip().startswith("|"):
            tbl.append(ln); continue
        flush_tbl()
        if re.match(r"^\s*([-*_])(\s*\1){2,}\s*$", ln):
            close_lists(); out.append("<hr>"); continue
        e = html.escape(ln)
        m = re.match(r"\s*(#{1,4})\s+(.*)", e)
        if m:
            close_lists(); n = min(len(m.group(1)) + 1, 4)
            out.append(f"<h{n}>{inl(m.group(2).strip('# '))}</h{n}>"); continue
        m = re.match(r"(\s*)([-*\u2022]|\d+[.)])\s+(.*)", e)
        if m:
            ind = len(m.group(1).replace("\t", "    ")); tag = "ol" if m.group(2)[0].isdigit() else "ul"
            close_lists(ind)
            if stack and stack[-1][0] == ind and stack[-1][1] != tag:
                out.append(f"</{stack.pop()[1]}>")
            if not stack or stack[-1][0] < ind:
                stack.append((ind, tag)); out.append(f"<{tag}>")
            out.append(f"<li>{inl(m.group(3))}</li>"); continue
        if not e.strip():
            continue
        close_lists(); out.append(f"<p>{inl(e)}</p>")
    close_lists(); flush_tbl()
    if code:
        out.append("</pre>")
    return "\n".join(out)


def svg_chart(hist, series, w=720, h=220):
    if len(hist) < 2:
        return "<p class=m>Data grafik tidak cukup.</p>"
    xm = max(p["t"] for p in hist) or 1
    ym = max([p[k] for p in hist for k, _, _ in series] + [1]) * 1.1
    L, R, T, B = 48, 10, 10, 24
    X = lambda t: L + (w - L - R) * t / xm
    Y = lambda v: T + (h - T - B) * (1 - v / ym)
    s = [f'<svg viewBox="0 0 {w} {h}" width="100%" role="img">']
    for i in range(5):
        v = ym * i / 4
        s.append(f'<line x1="{L}" x2="{w-R}" y1="{Y(v):.0f}" y2="{Y(v):.0f}" stroke="#d5dfe3"/><text x="{L-6}" y="{Y(v)+4:.0f}" font-size="11" text-anchor="end" fill="#5b6f78">{v:.0f}</text>')
    s.append(f'<text x="{L}" y="{h-6}" font-size="11" fill="#5b6f78">0 dtk</text><text x="{w-R}" y="{h-6}" font-size="11" text-anchor="end" fill="#5b6f78">{xm} dtk</text>')
    for k, c, _ in series:
        s.append(f'<polyline fill="none" stroke="{c}" stroke-width="2" points="{" ".join(f"{X(p["t"]):.1f},{Y(p[k]):.1f}" for p in hist)}"/>')
    lg = "".join(f'<span style="color:{c}">&#9632;</span> {n} &nbsp; ' for _, c, n in series)
    return "".join(s) + f'</svg><p class=m>{lg}</p>'


CSS = """body{margin:0;background:#e8eef0;color:#10222b;font:15px/1.6 system-ui,'Segoe UI',sans-serif}.w{max-width:960px;margin:0 auto;padding:28px 18px 60px}
h1{margin:0 0 4px;font-size:26px}h2{margin:28px 0 10px;font-size:19px}h3{margin:18px 0 6px;font-size:16px}.card{background:#fff;border:1px solid #c9d5da;border-radius:10px;padding:18px;margin-top:14px}
.m{color:#5b6f78;font-size:13px;margin:4px 0}.tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:10px}.t{background:#fff;border:1px solid #c9d5da;border-radius:8px;padding:10px 12px}
.t b{display:block;font-size:22px}.badge{display:inline-block;color:#fff;border-radius:99px;padding:3px 14px;font-weight:700}table{border-collapse:collapse;width:100%;font-size:13px}
th,td{text-align:right;padding:6px 8px;border-bottom:1px solid #e1e8eb}th:first-child,td:first-child{text-align:left;word-break:break-all}.sc{overflow-x:auto}code,pre{background:#eef3f4;border-radius:4px;font-size:13px}code{padding:1px 4px}pre{padding:10px;overflow-x:auto}hr{border:0;border-top:1px solid #d5dfe3;margin:18px 0}ul,ol{padding-left:22px;margin:6px 0}li{margin:3px 0}.card p{margin:8px 0}"""


def report_html(cfg, sm, ai, rules):
    e, a = html.escape, sm["agg"]
    col = {"Sehat": "#0a7c6e", "Perlu perhatian": "#a86a00", "Kritis": "#b3261e"}[sm["verdict"]]
    tiles = [("Total request", f"{a['reqs']:,.0f}"), ("Rata-rata RPS", f"{a['rps']:.1f}"), ("Median", f"{a['p50']:.0f} ms"),
             ("p95", f"{a['p95']:.0f} ms"), ("p99", f"{a['p99']:.0f} ms"), ("Gagal", f"{a['fail_pct']:.2f}%")]
    tl = "".join(f'<div class=t><span class=m>{n}</span><b>{v}</b></div>' for n, v in tiles)
    rows = "".join(f"<tr><td>{e(x['name'])}</td><td>{x['reqs']:.0f}</td><td>{x['fails']:.0f}</td><td>{x['avg']:.0f}</td><td>{x['p50']:.0f}</td><td>{x['p95']:.0f}</td><td>{x['p99']:.0f}</td><td>{x['max']:.0f}</td><td>{x['rps']:.1f}</td></tr>" for x in sm["endpoints"])
    frows = "".join(f"<tr><td>{e(f['method'])} {e(f['name'])}</td><td>{e(f['error'][:160])}</td><td>{f['count']}</td></tr>" for f in sm["failures"][:20]) or "<tr><td colspan=3>Tidak ada kegagalan.</td></tr>"
    pre = sm["pre"]
    ph = "".join(f"<li><code>{e(k)}</code>: {e(v)}</li>" for k, v in pre.get("headers", {}).items())
    pre_txt = f"Error: {e(pre['error'])}" if "error" in pre else f"Status {pre['status']}, TTFB {pre['ttfb_ms']} ms, ukuran {pre['size_kb']} KB (setelah dekompresi)"
    k = sm["knee"]
    kn = f"Puncak ±{k['peak_rps']:.0f} RPS tercapai di ±{k['users_at_peak']} user dari {k['max_users']} user." + (" Terindikasi jenuh." if k["saturated"] else " Belum terlihat titik jenuh.") if k else "Data belum cukup untuk mendeteksi titik jenuh."
    g = sm["gen"]
    why = e(sm["ai_err"]) if sm.get("ai_err") else "GEMINI_API_KEY belum diisi."
    body = md(ai) if ai else f"<p class=m>Narasi AI tidak tersedia. {why} Lihat temuan otomatis di bawah.</p>"
    cfgrows = "".join(f"<tr><td>{n}</td><td>{e(str(v))}</td></tr>" for n, v in [("Target", cfg["host"]), ("Jumlah user", cfg["users"]), ("Spawn rate", f"{cfg['spawn']}/dtk"), ("Durasi", f"{cfg['duration']} dtk"), ("Metode", cfg["method"]), ("Path", ", ".join(cfg["paths"])), ("Wait time", f"{cfg['wait_min']}–{cfg['wait_max']} dtk"), ("Spesifikasi server (input)", cfg.get("spec") or "-")])
    return f"""<!doctype html><html lang="id"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Laporan uji beban</title><style>{CSS}</style><div class="w">
<h1>Laporan uji beban</h1><p class=m>{e(cfg['host'])} &middot; {sm['when']} &middot; <span class=badge style="background:{col}">{sm['verdict']}</span></p>
{f'<p class=m><b>{e(sm["stop_reason"])}</b></p>' if sm['stop_reason'] else ''}<div class=tiles>{tl}</div>
<h2>Grafik</h2><div class=card><h3>Latensi (ms)</h3>{svg_chart(sm['hist'], [('p50','#0a7c6e','median'),('p95','#b3261e','p95')])}<h3>Throughput dan pengguna</h3>{svg_chart(sm['hist'], [('rps','#1d4ed8','RPS'),('users','#8a9aa2','user aktif')])}<p class=m>{e(kn)}</p></div>
<h2>Analisis</h2><div class=card>{body}</div><details class=card><summary><b>Temuan otomatis (berbasis aturan)</b></summary>{md(rules)}</details>
<h2>Per endpoint (ms)</h2><div class="card sc"><table><tr><th>Endpoint</th><th>Req</th><th>Gagal</th><th>Rata2</th><th>p50</th><th>p95</th><th>p99</th><th>Maks</th><th>RPS</th></tr>{rows}</table></div>
<h2>Kegagalan</h2><div class="card sc"><table><tr><th>Request</th><th>Error</th><th>Jumlah</th></tr>{frows}</table></div>
<h2>Konfigurasi dan konteks</h2><div class="card sc"><table>{cfgrows}</table><h3>Pengecekan awal target (1 request tanpa beban)</h3><p class=m>{pre_txt}</p><ul>{ph}</ul>
<h3>Generator beban (runner GitHub)</h3><p class=m>CPU rata-rata {g['cpu_avg']:.0f}%, maks {g['cpu_max']:.0f}%; RAM maks {g['mem_max']:.0f}%. Jika CPU mendekati 100%, hasil dibatasi generator.</p></div>
<p class=m>Hasil berasal dari satu runner GitHub dan jaringannya, bukan kapasitas maksimum server. Rekomendasi AI bersifat dugaan berbasis data ringkas; verifikasi dengan monitoring di server target.</p></div></html>"""


# ---------- eksekusi tes ----------
def run_test(cfg):
    try:
        d = os.path.join(OUT, datetime.now().strftime("%Y%m%d-%H%M%S"))
        os.makedirs(d)
        S.update(dir=d, res=[], stop_reason=None, verdict=None, ai_used=False, ai_err="", log="", col=None,
                 fagg=None, fhist=[], msg="Memeriksa target…")
        if not shutil.which("k6"):
            S.update(state="error", msg="k6 belum terpasang di runner. Periksa langkah 'Pasang k6' pada workflow."); return
        pre = preflight(cfg["host"], cfg["paths"][0], cfg["headers"])
        ramp = min(cfg["duration"], max(1, math.ceil(cfg["users"] / cfg["spawn"])))
        col = Collector(cfg["users"], ramp)
        S["col"] = col
        jpath = os.path.join(d, "k6.json")
        env = dict(os.environ, LT_HOST=cfg["host"], LT_PATHS=json.dumps(cfg["paths"]), LT_METHOD=cfg["method"],
                   LT_WAIT_MIN=str(cfg["wait_min"]), LT_WAIT_MAX=str(cfg["wait_max"]), LT_HEADERS=json.dumps(cfg["headers"]),
                   LT_BODY=cfg["body"], LT_TIMEOUT=str(cfg["timeout"]), LT_USERS=str(cfg["users"]), LT_RAMP=str(ramp),
                   LT_DURATION=str(cfg["duration"]), K6_NO_USAGE_REPORT="true", K6_SYSTEM_TAGS="status,method,name,error,error_code")
        cmd = ["k6", "run", "--no-color", "--out", f"json={jpath}", os.path.join(BASE, "script.js")]
        S.update(state="running", msg="Pengujian berjalan", t0=time.time())
        p = subprocess.Popen(cmd, env=env, stdout=open(os.path.join(d, "k6.log"), "w"), stderr=subprocess.STDOUT)
        S["proc"] = p
        stop = threading.Event()
        th = threading.Thread(target=tail_json, args=(jpath, col, stop), daemon=True)
        th.start()
        psutil.cpu_percent(None)
        sent = None
        while p.poll() is None:
            time.sleep(2)
            S["res"].append({"cpu": psutil.cpu_percent(None), "mem": psutil.virtual_memory().percent})
            col.hist()
            ag = col.agg()
            if S["stop_reason"] and sent is None:
                sent = time.time(); p.send_signal(signal.SIGINT)
            elif cfg["max_fail_pct"] and ag and ag["reqs"] >= 50 and ag["fail_pct"] >= cfg["max_fail_pct"] and sent is None:
                S["stop_reason"] = f"Dihentikan otomatis: gagal {ag['fail_pct']:.1f}% (batas {cfg['max_fail_pct']}%)."
                sent = time.time(); p.send_signal(signal.SIGINT)
            if sent and time.time() - sent > 40:
                p.kill()
        S.update(state="analyzing", msg="Menyusun laporan…")
        stop.set()
        th.join(timeout=300)
        agg = col.agg(final=True)
        if not agg:
            try:
                tail = open(os.path.join(d, "k6.log"), errors="replace").read()[-2000:]
            except Exception:
                tail = ""
            S.update(state="error", col=None, log=f"Kode keluar k6: {p.returncode}\n{tail}",
                     msg="Tidak ada request yang tercatat. Lihat log k6 di bawah."); return
        hist, eps, fails = col.hist(final=True), col.endpoints(), col.failures()
        S.update(fagg=agg, fhist=hist, col=None)
        try:
            os.remove(jpath)
        except OSError:
            pass
        res = S["res"] or [{"cpu": 0, "mem": 0}]
        gen = {"cpu_avg": sum(x["cpu"] for x in res) / len(res), "cpu_max": max(x["cpu"] for x in res), "mem_max": max(x["mem"] for x in res)}
        verdict = "Kritis" if agg["fail_pct"] >= 5 or agg["p95"] >= 3000 else "Perlu perhatian" if agg["fail_pct"] >= 1 or agg["p95"] >= 1000 else "Sehat"
        sm = {"agg": agg, "hist": hist, "endpoints": eps, "failures": fails, "gen": gen, "pre": pre,
              "knee": knee(hist), "verdict": verdict, "stop_reason": S["stop_reason"], "when": datetime.now().strftime("%Y-%m-%d %H:%M")}
        ai = None
        if GEMINI_KEY:
            S["msg"] = "Meminta analisis Gemini…"
            try:
                ai = gemini(cfg, sm); S["ai_used"] = True
            except Exception as ex:
                print("Gemini gagal:", ex, flush=True)
                S["ai_err"] = sm["ai_err"] = str(ex)[:700]
        with open(os.path.join(d, "riwayat.csv"), "w", newline="") as fh:
            w = csv.writer(fh); w.writerow(["detik", "user", "rps", "p50_ms", "p95_ms"])
            for h in hist:
                w.writerow([h["t"], h["users"], h["rps"], round(h["p50"], 1), round(h["p95"], 1)])
        with open(os.path.join(d, "endpoint.csv"), "w", newline="") as fh:
            w = csv.writer(fh); w.writerow(["endpoint", "request", "gagal", "rata2_ms", "p50_ms", "p95_ms", "p99_ms", "maks_ms", "rps"])
            for x in eps:
                w.writerow([x["name"], x["reqs"], x["fails"]] + [round(x[k], 1) for k in ("avg", "p50", "p95", "p99", "max", "rps")])
        with open(os.path.join(d, "report.html"), "w", encoding="utf-8") as f:
            f.write(report_html(cfg, sm, ai, rule_recs(cfg, sm)))
        with zipfile.ZipFile(os.path.join(d, "hasil.zip"), "w", zipfile.ZIP_DEFLATED) as z:
            for n in os.listdir(d):
                if n != "hasil.zip": z.write(os.path.join(d, n), n)
        S.update(state="done", verdict=verdict, msg="Selesai")
    except Exception as ex:
        S.update(state="error", msg=f"Error: {ex}")


def parse_cfg(j):
    if not j.get("consent"):
        raise ValueError("Centang pernyataan izin menguji host ini.")
    raw = (j.get("host") or "").strip()
    if "://" not in raw:
        raw = "https://" + raw
    u = check_target(raw)
    host = f"{u.scheme}://{u.netloc}"
    paths = [("/" + x.strip().lstrip("/")) for x in (j.get("paths") or "").splitlines() if x.strip()]
    if not paths:
        paths = [(u.path or "/") + (f"?{u.query}" if u.query else "")]
    g = lambda k, d, lo, hi: min(max(num(j.get(k), d) if j.get(k) not in (None, "") else d, lo), hi)
    heads = {}
    for ln in (j.get("headers") or "").splitlines():
        if ":" in ln:
            a, b = ln.split(":", 1); heads[a.strip()] = b.strip()
    wmin, wmax = g("wait_min", 1, 0, 60), g("wait_max", 3, 0, 120)
    method = (j.get("method") or "GET").upper()
    return {"host": host, "paths": paths[:30], "users": int(g("users", 50, 1, MAX_USERS)), "spawn": g("spawn", 5, 0.1, 500),
            "duration": int(g("duration", 120, 10, MAX_SECONDS)), "method": method if method in ("GET", "POST", "PUT", "DELETE", "HEAD") else "GET",
            "wait_min": wmin, "wait_max": max(wmin, wmax), "timeout": g("timeout", 30, 1, 120), "max_fail_pct": g("max_fail_pct", 0, 0, 100),
            "headers": heads, "body": (j.get("body") or "")[:5000], "spec": (j.get("spec") or "")[:500]}


# ---------- rute ----------
LOGIN = """<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1"><title>Masuk</title>
<body style="font:16px system-ui;background:#e8eef0;display:grid;place-items:center;height:100vh;margin:0"><form method=post action=/login style="background:#fff;padding:28px;border-radius:10px;border:1px solid #c9d5da;width:300px">
<h2 style="margin:0 0 12px">Uji Beban</h2><label>Kata sandi<input name=p type=password autofocus required style="width:100%;padding:10px;margin:6px 0 14px;box-sizing:border-box"></label>
<button style="width:100%;padding:10px;background:#0a7c6e;color:#fff;border:0;border-radius:6px;font:inherit">Masuk</button></form>"""


@app.before_request
def gate():
    if request.path != "/api/status" or S["state"] in ("running", "analyzing"):
        S["last"] = time.time()
    if request.path in ("/healthz", "/login") or not PASSWORD or session.get("ok"):
        return
    if request.path.startswith("/api/"):
        return jsonify(error="auth"), 401
    return Response(LOGIN)


@app.get("/healthz")
def healthz():
    return "ok"


@app.post("/login")
def login():
    if secrets.compare_digest(request.form.get("p", ""), PASSWORD):
        session["ok"] = True
    else:
        time.sleep(1.5)
    return redirect("/")


@app.get("/")
def index():
    return Response(open(os.path.join(BASE, "index.html"), encoding="utf-8").read() if os.path.exists(os.path.join(BASE, "index.html")) else PAGE)


@app.post("/api/start")
def start():
    if S["state"] in ("running", "analyzing"):
        return jsonify(error="Masih ada tes yang berjalan."), 409
    try:
        cfg = parse_cfg(request.get_json(force=True))
    except ValueError as e:
        return jsonify(error=str(e)), 400
    S.update(cfg=cfg, state="running", msg="Memulai…", dir=None, t0=time.time())
    threading.Thread(target=run_test, args=(cfg,), daemon=True).start()
    return jsonify(ok=True)


@app.post("/api/stop")
def stop():
    if S["state"] == "running" and not S["stop_reason"]:
        S["stop_reason"] = "Dihentikan manual."
    return jsonify(ok=True)


@app.get("/api/status")
def status():
    d, cfg, now = S["dir"], S["cfg"] or {}, time.time()
    col = S.get("col")
    if S.get("fagg") and S["state"] in ("analyzing", "done"):
        agg, hist = S["fagg"], S.get("fhist") or []
    elif col is not None:
        hist, agg = col.hist(), col.agg()
    else:
        agg, hist = None, []
    hist = hist[:: max(1, len(hist) // 400)]
    return jsonify(state=S["state"], msg=S["msg"], elapsed=round(now - S["t0"]) if S["state"] == "running" else 0,
                   duration=cfg.get("duration", 0), agg=agg, hist=hist,
                   stop_reason=S["stop_reason"], verdict=S["verdict"], ai=S["ai_used"], gemini=bool(GEMINI_KEY), ai_err=S.get("ai_err", ""),
                   log=S.get("log", "") or (open(os.path.join(d, "k6.log"), errors="replace").read()[-1800:] if d and S["state"] == "running" and os.path.exists(os.path.join(d, "k6.log")) else ""),
                   idle_left=max(0, round(IDLE_MIN * 60 - (now - S["last"]))), uptime_left=max(0, round(MAX_UPTIME_MIN * 60 - (now - START))),
                   max_users=MAX_USERS, max_seconds=MAX_SECONDS)


def _file(name, dl):
    if not S["dir"] or not os.path.exists(os.path.join(S["dir"], name)):
        return "Belum ada laporan.", 404
    return send_file(os.path.join(S["dir"], name), as_attachment=True, download_name=dl)


@app.get("/api/report")
def report():
    return _file("report.html", f"laporan-uji-beban-{datetime.now():%Y%m%d-%H%M}.html")


@app.get("/api/zip")
def zipf():
    return _file("hasil.zip", f"data-uji-beban-{datetime.now():%Y%m%d-%H%M}.zip")


@app.get("/api/preview")
def preview():
    p = os.path.join(S["dir"] or "", "report.html")
    return Response(open(p, encoding="utf-8").read()) if os.path.exists(p) else ("Belum ada laporan.", 404)


@app.post("/api/shutdown")
def shutdown():
    if S["state"] in ("running", "analyzing"):
        return jsonify(error="Hentikan tes dulu."), 409
    threading.Timer(1.0, lambda: os._exit(0)).start()
    return jsonify(ok=True)


def watchdog():
    while True:
        time.sleep(5)
        if S["state"] in ("running", "analyzing"):
            continue
        if time.time() - S["last"] > IDLE_MIN * 60:
            print("Mati: tidak ada aktivitas.", flush=True); os._exit(0)
        if time.time() - START > MAX_UPTIME_MIN * 60:
            print("Mati: batas waktu job.", flush=True); os._exit(0)


PAGE = r"""<!doctype html><html lang="id"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Uji Beban</title>
<link href="https://fonts.googleapis.com/css2?family=Schibsted+Grotesk:wght@400;500;700&display=swap" rel="stylesheet">
<style>
:root{--ink:#10222b;--mist:#e8eef0;--line:#c9d5da;--sig:#0a7c6e;--bad:#b3261e;--warn:#a86a00;--mut:#5b6f78}
*{box-sizing:border-box}body{margin:0;background:var(--mist);color:var(--ink);font:16px/1.55 "Schibsted Grotesk",system-ui,sans-serif}
.wrap{max-width:1180px;margin:0 auto;padding:22px 18px 60px}header{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap;margin-bottom:18px}
h1{font-size:28px;margin:0;letter-spacing:-.02em}h2{margin:0 0 6px;font-size:21px}.mut{color:var(--mut);font-size:14px}
.grid{display:grid;grid-template-columns:minmax(300px,390px) 1fr;gap:18px;align-items:start}@media(max-width:860px){.grid{grid-template-columns:1fr}}
.card{background:#fff;border:1px solid var(--line);border-radius:10px;padding:20px}
label{display:block;font-weight:500;font-size:14px;margin:14px 0 4px}
input,select,textarea{width:100%;font:inherit;padding:9px 11px;border:1px solid var(--line);border-radius:6px;background:#fff;color:var(--ink)}
:focus-visible{outline:3px solid #7cc9bf;outline-offset:1px}.host{font-size:18px;padding:12px 14px}.two{display:grid;grid-template-columns:1fr 1fr;gap:12px}
.chk{display:flex;gap:10px;align-items:flex-start;font-weight:400;margin:16px 0}.chk input{width:auto;margin-top:5px}
details{margin-top:14px;border-top:1px solid var(--line);padding-top:12px}summary{cursor:pointer;font-weight:500}
button{font:inherit;cursor:pointer;border-radius:8px;border:1px solid var(--line);background:#fff;padding:9px 16px;color:var(--ink)}
button.go{width:100%;background:var(--sig);border-color:var(--sig);color:#fff;font-weight:700;padding:13px;font-size:17px}button:disabled{opacity:.5;cursor:not-allowed}
.err{color:var(--bad);font-weight:500;margin:10px 0 0}.tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(120px,1fr));gap:10px;margin:14px 0}
.tile{border:1px solid var(--line);border-radius:8px;padding:8px 12px}.tile b{display:block;font-size:24px;font-variant-numeric:tabular-nums}
.bar{height:6px;background:#dbe5e8;border-radius:9px;overflow:hidden}.bar i{display:block;height:100%;background:var(--sig);transition:width .6s}
.acts{display:flex;gap:10px;flex-wrap:wrap;margin-top:14px}.acts a{text-decoration:none}.empty{padding:40px 8px;text-align:center}
iframe{width:100%;height:560px;border:1px solid var(--line);border-radius:8px;margin-top:14px;background:#fff}
@media(prefers-reduced-motion:reduce){*{transition:none!important}}
</style>
<div class="wrap"><header><div><h1>Uji Beban</h1><div class="mut" id="life"></div></div><button id="off">Matikan server</button></header>
<div class="grid"><form class="card" id="f" onsubmit="return false">
<label for="host" style="margin-top:0">Alamat situs yang diuji</label><input class="host" id="host" placeholder="contoh.com" autocomplete="off">
<label class="chk"><input type="checkbox" id="consent"><span>Saya pemilik situs ini atau punya izin tertulis untuk mengujinya.</span></label>
<button class="go" id="go">Mulai uji</button><div class="err" id="err" role="alert"></div>
<details><summary>Pengaturan lanjutan</summary>
<div class="two"><div><label for="users">Jumlah user</label><input id="users" type="number" value="50" min="1"></div><div><label for="spawn">User baru per detik</label><input id="spawn" type="number" value="5" min="0.1" step="0.1"></div></div>
<div class="two"><div><label for="duration">Durasi (detik)</label><input id="duration" type="number" value="120" min="10"></div><div><label for="method">Metode</label><select id="method"><option>GET</option><option>POST</option><option>PUT</option><option>DELETE</option><option>HEAD</option></select></div></div>
<label for="paths">Path (satu per baris)</label><textarea id="paths" rows="3" placeholder="/&#10;/produk&#10;/api/data"></textarea>
<div class="two"><div><label for="wmin">Jeda minimum (dtk)</label><input id="wmin" type="number" value="1" min="0" step="0.5"></div><div><label for="wmax">Jeda maksimum (dtk)</label><input id="wmax" type="number" value="3" min="0" step="0.5"></div></div>
<div class="two"><div><label for="timeout">Timeout request (dtk)</label><input id="timeout" type="number" value="30"></div><div><label for="mf">Berhenti jika gagal ≥ (%)</label><input id="mf" type="number" value="0" min="0"></div></div>
<label for="hdr">Header kustom (Nama: nilai)</label><textarea id="hdr" rows="2"></textarea>
<label for="body">Body (untuk POST/PUT)</label><textarea id="body" rows="2"></textarea>
<label for="spec">Spesifikasi server target (opsional)</label><textarea id="spec" rows="2" placeholder="mis. 2 vCPU, 4 GB RAM, Nginx + PHP-FPM + MySQL"></textarea>
<p class="mut" id="lim"></p></details></form>
<section class="card" id="stage" aria-live="polite"></section></div></div>
<script>
const $=s=>document.querySelector(s),v=id=>$(id).value;let last={};
async function api(p,o){const r=await fetch(p,o);if(r.status==401){location.reload();return{}}return r.json().catch(()=>({}))}
$('#go').onclick=async()=>{$('#err').textContent='';const r=await api('/api/start',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({host:v('#host'),consent:$('#consent').checked,users:v('#users'),spawn:v('#spawn'),duration:v('#duration'),method:v('#method'),paths:v('#paths'),wait_min:v('#wmin'),wait_max:v('#wmax'),timeout:v('#timeout'),max_fail_pct:v('#mf'),headers:v('#hdr'),body:v('#body'),spec:v('#spec')})});if(r.error)$('#err').textContent=r.error;else tick()};
$('#off').onclick=async()=>{if(!confirm('Matikan server? Alamat ini tidak bisa dibuka lagi sampai workflow dijalankan ulang.'))return;const r=await api('/api/shutdown',{method:'POST'});$('#stage').innerHTML=r.error?`<p class="err">${r.error}</p>`:'<div class="empty"><h2>Server dimatikan</h2><p class="mut">Jalankan workflow lagi dari tab Actions untuk memulai kembali.</p></div>'};
const fx=(n,d=0)=>Number(n||0).toLocaleString('id-ID',{maximumFractionDigits:d});
function chart(h){if(h.length<2)return'<p class="mut">Menunggu data pertama…</p>';const W=760,H=270,L=50,R=12,T=12,B=26,xm=Math.max(...h.map(p=>p.t))||1,pm=Math.max(...h.map(p=>p.p95),1)*1.15,rm=Math.max(...h.map(p=>p.rps),1)*1.15,um=Math.max(...h.map(p=>p.users),1)*1.15;
const X=t=>L+(W-L-R)*t/xm,Y=(a,m)=>T+(H-T-B)*(1-a/m),ln=(k,m)=>h.map(p=>X(p.t).toFixed(1)+','+Y(p[k],m).toFixed(1)).join(' ');
let g='';for(let i=0;i<5;i++){const y=Y(pm*i/4,pm);g+=`<line x1="${L}" x2="${W-R}" y1="${y}" y2="${y}" stroke="#dbe5e8"/><text x="${L-6}" y="${y+4}" font-size="11" text-anchor="end" fill="#5b6f78">${fx(pm*i/4)}</text>`}
return`<svg viewBox="0 0 ${W} ${H}" width="100%" role="img" aria-label="Grafik latensi p95, RPS, dan user aktif">${g}<polygon fill="#e3ebee" points="${X(h[0].t)},${H-B} ${ln('users',um)} ${X(h[h.length-1].t)},${H-B}"/><polyline fill="none" stroke="#1d4ed8" stroke-width="2" points="${ln('rps',rm)}"/><polyline fill="none" stroke="#b3261e" stroke-width="2.5" points="${ln('p95',pm)}"/><text x="${L}" y="${H-7}" font-size="11" fill="#5b6f78">0 dtk</text><text x="${W-R}" y="${H-7}" font-size="11" text-anchor="end" fill="#5b6f78">${xm} dtk</text></svg><p class="mut"><b style="color:#b3261e">&#9632;</b> p95 (ms, sumbu kiri) &nbsp; <b style="color:#1d4ed8">&#9632;</b> RPS (maks ${fx(rm/1.15,1)}) &nbsp; <b style="color:#b8c7cc">&#9632;</b> user aktif (maks ${fx(um/1.15)})</p>`}
function render(s){last=s;const busy=s.state=='running'||s.state=='analyzing';$('#go').disabled=busy;$('#lim').textContent=`Batas: ${s.max_users} user, ${s.max_seconds} detik. Narasi AI: ${s.gemini?'aktif':'tidak aktif (tanpa GEMINI_API_KEY)'}.`;
$('#life').textContent=`Server mati otomatis jika diam ${Math.ceil(s.idle_left/60)} menit, atau dalam ${Math.floor(s.uptime_left/60)} menit.`;
const st=$('#stage');if(s.state=='idle'){st.innerHTML='<div class="empty"><h2>Belum ada tes</h2><p class="mut">Isi alamat situs, centang izin, lalu klik “Mulai uji”. Semua pengaturan lain sudah punya nilai bawaan.</p></div>';return}
const a=s.agg||{},pct=s.state=='running'&&s.duration?Math.min(100,100*s.elapsed/s.duration):100;
const title={running:'Pengujian berjalan',analyzing:s.msg,done:'Tes selesai',error:'Tes gagal'}[s.state];
let h=`<h2>${title}${s.verdict?` — ${s.verdict}`:''}</h2><p class="mut">${s.state=='running'?`${s.elapsed} dari ${s.duration} detik`:s.msg}${s.stop_reason?' · '+s.stop_reason:''}</p>`;
if(s.state!='error'){h+=`<div class="bar" aria-hidden="true"><i style="width:${pct}%"></i></div><div class="tiles"><div class="tile"><span class="mut">User aktif</span><b>${fx((s.hist[s.hist.length-1]||{}).users)}</b></div><div class="tile"><span class="mut">Request/detik</span><b>${fx(a.rps,1)}</b></div><div class="tile"><span class="mut">p95 (ms)</span><b>${fx(a.p95)}</b></div><div class="tile"><span class="mut">Gagal</span><b>${fx(a.fail_pct,2)}%</b></div></div>${chart(s.hist)}`}
if(s.state=='running')h+='<div class="acts"><button id="stp">Hentikan tes</button></div>';
if(s.state=='done')h+=`<div class="acts"><a href="/api/report"><button>Unduh laporan (.html)</button></a><a href="/api/zip"><button>Unduh data mentah (.zip)</button></a><button id="pv">Pratinjau laporan</button></div><p class="mut">${s.ai?'Laporan memuat analisis Gemini.':'Laporan memuat temuan otomatis berbasis aturan.'+(s.gemini&&s.ai_err?' Narasi Gemini gagal: '+s.ai_err.replace(/</g,'&lt;'):'')}</p><div id="pvbox"></div>`;
st.innerHTML=h;if((s.state=='error'||s.state=='running')&&s.log){const pr=document.createElement('pre');pr.style.cssText='white-space:pre-wrap;word-break:break-all;background:#eef3f4;padding:12px;border-radius:6px;font-size:12px;max-height:340px;overflow:auto';pr.textContent=s.log;st.appendChild(pr)}const b=$('#stp');if(b)b.onclick=()=>api('/api/stop',{method:'POST'});const p=$('#pv');if(p)p.onclick=()=>{$('#pvbox').innerHTML='<iframe src="/api/preview" title="Pratinjau laporan"></iframe>'}}
async function tick(){render(await api('/api/status'))}
let busyPrev=false;setInterval(async()=>{const s=await api('/api/status');if(!s.state)return;const same=s.state==last.state&&s.state=='done'&&!busyPrev;busyPrev=false;if(!same)render(s)},2000);tick();
</script></html>"""

if __name__ == "__main__":
    threading.Thread(target=watchdog, daemon=True).start()
    print(f"Uji Beban di http://127.0.0.1:{PORT} | password={'ya' if PASSWORD else 'TIDAK (tanpa kata sandi!)'} | gemini={'ya' if GEMINI_KEY else 'tidak'}", flush=True)
    app.run(host="127.0.0.1", port=PORT, threaded=True)

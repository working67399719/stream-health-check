#!/usr/bin/env python3
"""Scheduled sync job.

Fetches numbered chunks from an upstream endpoint during fixed daily
windows and writes them with a manifest for later reconciliation.
Usage: sync_job.py --job {job-a,job-b,job-c,job-d,job-e,job-f,job-g,job-h,job-i,job-j,job-k,job-l} [--test-minutes N]
All times Asia/Hong_Kong.
"""
import argparse
import itertools
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import requests

TZ = ZoneInfo("Asia/Hong_Kong")
BASE = os.path.dirname(os.path.abspath(__file__))
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36")
CHANNEL = "903"
API_CHANNEL = "2"
LIVE_URL = f"https://www.881903.com/live/{CHANNEL}"
SRC_D = "https://rthkradio2-live.akamaized.net/hls/live/2040078/radio2/index_64_a.m3u8"
SRC_J = "https://1603884249.rsc.cdn77.org/1603884249/index.m3u8"  # Metro 《盡訴心中情》 trial 2026-12-20
# Full-file (unedited) target format: HE-AAC v2 64 kbps (2026-12-17).
# This job packs raw stream segments without transcoding; the host
# converts the full file to 64 kbps when the backup is used.
FULL_FILE_BITRATE_KBPS = 64

# job -> daily window (includes lead time and buffer)
def window_for(job, day):
    """Return (start_dt, end_dt) in HKT for the given date, or None."""
    wd = day.weekday()
    def at(h, m):
        return datetime(day.year, day.month, day.day, h, m, tzinfo=TZ)
    if job == "job-a":
        end = at(6, 40) if wd < 5 else at(6, 10)
        return at(1, 45), end
    if job == "job-b":
        if wd >= 5:
            return None
        return at(6, 45), at(8, 10)
    if job == "job-c":
        if wd >= 5:
            return None
        return at(11, 45), at(14, 10)
    if job == "job-d":
        if wd >= 5:
            return None
        return at(20, 55), at(22, 10)
    if job == "job-e":
        if wd != 5:
            return None
        return at(6, 45), at(9, 10)
    if job == "job-f":
        if wd != 5:
            return None
        return at(14, 45), at(17, 10)
    if job == "job-g":
        if wd != 5:
            return None
        return at(19, 45), at(22, 10)
    if job == "job-h":
        if wd != 6:
            return None
        return at(13, 45), at(16, 10)
    if job == "job-i":
        if wd != 4:
            return None
        return at(11, 15), at(12, 10)
    if job == "job-k":
        # One-off: 2026年度叱咤樂壇流行榜頒獎典禮, 2027-01-01 19:00-24:00 HKT
        # on 903; buffer to 00:10 next day.
        if (day.year, day.month, day.day) != (2027, 1, 1):
            return None
        return at(18, 50), at(0, 10) + timedelta(days=1)
    if job == "job-l":
        # One-off: 2026年度叱咤樂壇流行榜頒獎典禮前奏, 2027-01-01 18:00-19:00
        # HKT on 903, recorded and uploaded separately from the awards.
        if (day.year, day.month, day.day) != (2027, 1, 1):
            return None
        return at(17, 58), at(19, 10)
    if job == "job-j":
        # 《盡訴心中情》 Sunday 22:00-24:00 trial; buffer 21:55-00:10 next day
        if wd != 6:
            return None
        return at(21, 55), at(0, 10) + timedelta(days=1)
    raise ValueError(job)


def resolve_window(job):
    """Pick today's window, or tomorrow's if today's already ended and the
    trigger clearly fired early for tomorrow (manual dispatch)."""
    now = datetime.now(TZ)
    for offset in (0, 1):
        day = (now + timedelta(days=offset)).date()
        win = window_for(job, day)
        if win is None:
            continue
        start, end = win
        if now < end:
            return day, start, end
    raise SystemExit("no upcoming window found")


# ---------------- minting (parallel racing) ----------------

def mint_one(tag, deadline):
    session = requests.Session()
    session.headers.update({"User-Agent": UA})
    attempt = 0
    while time.time() < deadline:
        attempt += 1
        try:
            session.get(LIVE_URL, timeout=15)
            r = session.get(
                f"https://www.881903.com/api/live/src/{API_CHANNEL}",
                headers={"Referer": LIVE_URL,
                         "Accept": "application/json, text/plain, */*",
                         "X-Requested-With": "XMLHttpRequest"}, timeout=15)
            playlist_url = r.json()["response"]["livePlaylistUrl"]
            rr = session.get(playlist_url,
                             headers={"Referer": LIVE_URL,
                                      "Sec-Fetch-Dest": "script",
                                      "Sec-Fetch-Mode": "no-cors",
                                      "Sec-Fetch-Site": "same-site",
                                      "Accept": "*/*"}, timeout=15)
            if not rr.ok:
                continue
            ppath = f"/tmp/playlist-{tag}-{os.getpid()}.js"
            spath = f"/tmp/stream-{tag}-{os.getpid()}.json"
            with open(ppath, "wb") as fh:
                fh.write(rr.content)
            out = subprocess.run(
                ["node", os.path.join(BASE, "decode.mjs"), ppath, spath],
                capture_output=True, text=True, timeout=30)
            if "OK host=" in out.stdout:
                with open(spath) as fh:
                    m3u8 = json.load(fh)["url"]
                master = session.get(m3u8, headers={"Referer": LIVE_URL}, timeout=15)
                if master.ok:
                    variant = [l.strip() for l in master.text.splitlines()
                               if l.strip() and not l.startswith("#")][0]
                    return session, urllib.parse.urljoin(m3u8, variant), attempt
        except Exception:
            time.sleep(0.5)
    return None


def mint_parallel(racers=4, timeout=180):
    deadline = time.time() + timeout
    with ThreadPoolExecutor(max_workers=racers) as ex:
        futs = [ex.submit(mint_one, f"r{i}", deadline) for i in range(racers)]
        while time.time() < deadline:
            for fut in futs:
                if fut.done() and fut.result():
                    return fut.result()
            time.sleep(0.2)
    raise RuntimeError("parallel mint failed")


# ---------------- worker ----------------

class SyncWorker:
    def __init__(self, outdir, end_ts):
        self.outdir = outdir
        self.end_ts = end_ts
        self.lock = threading.Lock()
        self.downloaded = {}
        self.keys = set()
        os.makedirs(os.path.join(outdir, "segments"), exist_ok=True)
        self.manifest_path = os.path.join(outdir, "manifest.jsonl")
        if os.path.exists(self.manifest_path):
            for line in open(self.manifest_path):
                try:
                    rec = json.loads(line)
                    self.downloaded[rec["seg"]] = rec
                    self.keys.add(rec.get("key") or rec["seg"])
                except Exception:
                    pass

    def save_segment(self, name, content, duration, backfilled=False,
                     key=None, seq=None):
        key = key or name
        with self.lock:
            if name in self.downloaded or key in self.keys:
                return False
            path = os.path.join(self.outdir, "segments", name)
            tmp = path + f".tmp{os.getpid()}.{threading.get_ident()}"
            with open(tmp, "wb") as fh:
                fh.write(content)
                fh.flush(); os.fsync(fh.fileno())
            os.replace(tmp, path)
            m = re.search(r"(\d+)\.(?:aac|ts)$", name)
            rec = {"seg": name, "key": key,
                   "seq": seq if seq is not None else (int(m.group(1)) if m else None),
                   "duration": float(duration), "bytes": len(content),
                   "downloaded_at_hkt": datetime.now(TZ).isoformat()}
            if backfilled:
                rec["backfilled"] = True
            with open(self.manifest_path, "a") as fh:
                fh.write(json.dumps(rec) + "\n")
                fh.flush(); os.fsync(fh.fileno())
            self.downloaded[name] = rec
            self.keys.add(key)
            return True

    def worker(self, wid):
        session = chunks_url = None
        failures = 0
        while time.time() < self.end_ts:
            try:
                if session is None:
                    t0 = time.time()
                    session, chunks_url, att = mint_parallel(
                        racers=4, timeout=max(30, self.end_ts - time.time()))
                    print(f"worker{wid} minted in {time.time()-t0:.0f}s "
                          f"(winner attempts={att})", flush=True)
                resp = session.get(chunks_url, headers={"Referer": LIVE_URL},
                                   timeout=15)
                if resp.status_code == 403:
                    print(f"worker{wid} chunks 403, re-minting", flush=True)
                    session = None
                    continue
                resp.raise_for_status()
                progressed = False
                for dur, name in re.findall(r"#EXTINF:([\d.]+),\n(\S+)", resp.text):
                    if name in self.downloaded:
                        continue
                    seg = session.get(urllib.parse.urljoin(chunks_url, name),
                                      headers={"Referer": LIVE_URL}, timeout=15)
                    if seg.status_code == 403:
                        session = None
                        break
                    seg.raise_for_status()
                    if self.save_segment(name, seg.content, dur):
                        progressed = True
                failures = 0
                time.sleep(2 if progressed else 3)
            except Exception as exc:
                failures += 1
                print(f"worker{wid} error {failures}: {exc}", flush=True)
                if failures >= 3:
                    session = None
                    failures = 0
                time.sleep(min(15, 2 * failures))


    def worker_hls(self, wid, src_url=None):
        """Plain HLS source: poll playlist, download new segments,
        reconnect with backoff on any failure."""
        src_url = src_url or SRC_D
        playlist_url = src_url
        session = requests.Session()
        session.headers.update({"User-Agent": UA})
        failures = 0
        while time.time() < self.end_ts:
            try:
                resp = session.get(playlist_url, timeout=15)
                resp.raise_for_status()
                progressed = False
                dur = 10.0
                media_seq = None
                seg_index = 0
                for line in resp.text.splitlines():
                    line = line.strip()
                    if line.startswith("#EXT-X-MEDIA-SEQUENCE:"):
                        try:
                            media_seq = int(line.split(":", 1)[1])
                        except Exception:
                            media_seq = None
                    elif line.startswith("#EXTINF:"):
                        try:
                            dur = float(line.split(":")[1].split(",")[0])
                        except Exception:
                            dur = 10.0
                    elif line and not line.startswith("#"):
                        if line.split("?")[0].endswith(".m3u8"):
                            # master playlist -> follow variant
                            playlist_url = urllib.parse.urljoin(playlist_url, line)
                            break
                        # Metro segment basenames repeat every minute
                        # (e.g. 20-05016.ts under a dated path), so
                        # de-duplicate on the full segment path and
                        # name files by media sequence, never basename.
                        seg_url = urllib.parse.urljoin(playlist_url, line)
                        key = urllib.parse.urlparse(seg_url).path
                        seq = (media_seq + seg_index
                               if media_seq is not None else None)
                        seg_index += 1
                        if key in self.keys:
                            continue
                        base = os.path.basename(key)
                        name = f"hls_{seq}_{base}" if seq is not None else base
                        seg = session.get(seg_url, timeout=15)
                        seg.raise_for_status()
                        if self.save_segment(name, seg.content, dur,
                                             key=key, seq=seq):
                            progressed = True
                failures = 0
                time.sleep(2 if progressed else 3)
            except Exception as exc:
                failures += 1
                print(f"worker{wid} error {failures}: {exc}", flush=True)
                session = requests.Session()
                session.headers.update({"User-Agent": UA})
                time.sleep(min(15, 2 * failures))

    # ---- gap backfill by constructed segment names ----
    @staticmethod
    def gap_candidates(prev, nxt):
        pa = prev["seg"].split("_")
        prefix = pa[0] + "_" + pa[1]
        prev_ts, prev_seq = int(pa[2]), int(pa[3].split(".")[0])
        missing = list(range(prev_seq + 1, nxt["seq"]))
        if not missing:
            return {}
        next_ts = int(nxt["seg"].split("_")[2])
        total = next_ts - prev_ts
        base = round(prev["duration"] * 1000) + len(missing) * 11981
        k = round((total - base) / 139)
        cands = {s: {} for s in missing}
        combos = (itertools.combinations(range(len(missing)), k)
                  if 0 <= k <= len(missing) else [()])
        for combo in combos:
            ts = prev_ts + round(prev["duration"] * 1000)
            for i, seq in enumerate(missing):
                dur = 12.120 if i in combo else 11.981
                for delta in (-1, 0, 1):
                    cands[seq][f"{prefix}_{ts + delta}_{seq}.aac"] = dur
                ts += round(dur * 1000)
        return {s: list(v.items()) for s, v in cands.items()}

    def backfill(self):
        with self.lock:
            by_seq = {r["seq"]: r for r in self.downloaded.values() if r.get("seq")}
        if not by_seq:
            return 0
        seqs = sorted(by_seq)
        gaps = [(by_seq[a], by_seq[b]) for a, b in zip(seqs, seqs[1:]) if b - a > 1]
        if not gaps:
            return 0
        session, chunks_url, _ = mint_parallel()
        recovered = 0
        for prev, nxt in gaps:
            for seq, names in self.gap_candidates(prev, nxt).items():
                if seq in by_seq:
                    continue
                for name, dur in names:
                    try:
                        resp = session.get(urllib.parse.urljoin(chunks_url, name),
                                           headers={"Referer": LIVE_URL}, timeout=15)
                    except Exception:
                        continue
                    if resp.ok and len(resp.content) > 10000:
                        if self.save_segment(name, resp.content, dur, backfilled=True):
                            recovered += 1
                        break
        print(f"backfill recovered={recovered}", flush=True)
        return recovered

    def backfill_loop(self):
        time.sleep(30)
        while time.time() < self.end_ts:
            try:
                self.backfill()
            except Exception as exc:
                print(f"backfill error: {exc}", flush=True)
            time.sleep(120)

    def summary(self, job, day, start, end):
        seqs = sorted(r["seq"] for r in self.downloaded.values() if r.get("seq"))
        gaps = []
        if seqs:
            have = set(seqs)
            run = None
            for s in range(seqs[0], seqs[-1] + 1):
                if s not in have and run is None:
                    run = [s, s]
                elif s in have and run is not None:
                    gaps.append(run); run = None
            if run:
                gaps.append(run)
        data = {
            "job": job,
            "date_hkt": str(day),
            "window_hkt": [start.isoformat(), end.isoformat()],
            "segments": len(self.downloaded),
            "seq_first": seqs[0] if seqs else None,
            "seq_last": seqs[-1] if seqs else None,
            "captured_seconds": round(sum(r["duration"] for r in
                                          self.downloaded.values()), 1),
            "gaps_seq_ranges": gaps,
            "full_file_bitrate_kbps": FULL_FILE_BITRATE_KBPS,
            "finished_hkt": datetime.now(TZ).isoformat(),
        }
        with open(os.path.join(self.outdir, "summary.json"), "w") as fh:
            json.dump(data, fh, ensure_ascii=False, indent=2)
        print(json.dumps(data, ensure_ascii=False), flush=True)
        return data


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--job", required=True,
                    choices=["job-a", "job-b", "job-c", "job-d", "job-e", "job-f", "job-g", "job-h", "job-i", "job-j", "job-k", "job-l"])
    ap.add_argument("--test-minutes", type=float, default=0,
                    help="run immediately for N minutes (manual test)")
    args = ap.parse_args()
    global CHANNEL, API_CHANNEL, LIVE_URL
    if args.job == "job-a":
        CHANNEL, API_CHANNEL = "881", "1"
    else:
        CHANNEL, API_CHANNEL = "903", "2"
    LIVE_URL = f"https://www.881903.com/live/{CHANNEL}"

    if args.test_minutes:
        now = datetime.now(TZ)
        day, start = now.date(), now
        end = now + timedelta(minutes=args.test_minutes)
    else:
        day, start, end = resolve_window(args.job)
        now = datetime.now(TZ)
        if now < start:
            wait = (start - now).total_seconds()
            print(f"{args.job} {day}: waiting {wait/60:.0f} min "
                  f"until {start.isoformat()}", flush=True)
            while datetime.now(TZ) < start:
                time.sleep(min(300, (start - datetime.now(TZ)).total_seconds()))
        else:
            print(f"{args.job} {day}: starting late at "
                  f"{now.isoformat()} (window {start.isoformat()}.."
                  f"{end.isoformat()})", flush=True)

    outdir = os.path.join("out", f"{args.job}-{day}")
    rec = SyncWorker(outdir, end.timestamp())
    print(f"sync {args.job} {day} until {end.isoformat()} "
          f"-> {outdir}", flush=True)
    if args.job in ("job-d", "job-j"):
        src = SRC_J if args.job == "job-j" else SRC_D
        threads = [threading.Thread(target=rec.worker_hls, args=(0, src), daemon=True),
                   threading.Thread(target=rec.worker_hls, args=(1, src), daemon=True)]
    else:
        threads = [threading.Thread(target=rec.worker, args=(0,), daemon=True),
                   threading.Thread(target=rec.worker, args=(1,), daemon=True),
                   threading.Thread(target=rec.backfill_loop, daemon=True)]
    for t in threads:
        t.start()
    while time.time() < end.timestamp():
        time.sleep(5)
    if args.job not in ("job-d", "job-j"):
        try:
            rec.backfill()
        except Exception as exc:
            print(f"final backfill error: {exc}", flush=True)
    data = rec.summary(args.job, day, start, end)
    if data["segments"] == 0:
        print("ERROR: no chunks captured", flush=True)
        sys.exit(1)


if __name__ == "__main__":
    main()

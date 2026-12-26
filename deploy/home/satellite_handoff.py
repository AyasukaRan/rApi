"""Single-switch satellite releases, driven under the node's release lock.

The launcher owns image, configuration, ledger and restart-policy checks.
Its journal survives a lost management connection. A worker only retires
a generation after a separate drain of requests, connections and payments.
"""
import os
from pathlib import Path
import time


def selected_slot(marker: Path):
    if marker.is_symlink() or marker.parent.is_symlink() or not marker.parent.is_dir():
        raise RuntimeError("unsafe_slot_marker")
    if not marker.exists():
        return "green"
    if not marker.is_file() or marker.read_bytes() != b"blue\n":
        raise RuntimeError("invalid_slot_marker")
    return "blue"


def select_slot(marker: Path, previous, target):
    """Caddy checks this file on each request, including on existing connections."""
    if {previous, target} != {"blue", "green"} or selected_slot(marker) != previous:
        raise RuntimeError("unexpected_active_slot")
    if target == "blue":
        # Link an already fsynced inode. Never replace a competing marker.
        temp = marker.with_name(f".slot-{os.getpid()}-{time.monotonic_ns()}")
        with temp.open("xb") as file:
            try:
                os.fchmod(file.fileno(), 0o600)
                file.write(b"blue\n")
                file.flush()
                os.fsync(file.fileno())
                os.link(temp, marker)
            finally:
                temp.unlink(missing_ok=True)
    else:
        marker.unlink()
    directory = os.open(marker.parent, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    if selected_slot(marker) != target:
        raise RuntimeError("slot_change_not_visible")


def check_service_health(sample, candidate):
    if set(sample) != {"blue", "green"}:
        raise RuntimeError("missing_slot_evidence")
    for lane in sample.values():
        if any(type(lane.get(k)) is not int or lane[k] < 0
               for k in ("ok", "requests", "5xx", "errors")):
            raise RuntimeError("invalid_request_counts")
        if lane["errors"] or lane["5xx"] or lane["ok"] > lane["requests"]:
            raise RuntimeError("request_or_settlement_failed")
    return sample[candidate]["ok"]


def check_database_pressure(pressure):
    # A long-running inference holds no account lock. Check blocked database
    # work, independently of the number of active model requests.
    if (pressure["oldest_ms"] >= 1150 or pressure["max_lock_ms"] >= 650
            or (pressure["avg_locked"] >= 14 and pressure["oldest_ms"] >= 550)
            or pressure["sync_ms"] >= 7500):
        raise RuntimeError("settlement_or_sync_stalled")


def handoff(release, previous, candidate):
    """Promote once and observe on that route. Never split traffic by request.

    A successful trial stays live. On failure, return only *new* requests to
    the verified predecessor. Even a failed candidate can have active streams.
    An interrupted trial must be recovered before another attempt can start.
    """
    if {previous, candidate} != {"blue", "green"}:
        raise RuntimeError("invalid_slot_pair")
    if release.st["phase"] == "observing":
        # A new invocation after interruption has no continuous observation.
        # Restore before retrying. The driver checks both pinned identities.
        release.restore_previous()
        raise RuntimeError("interrupted_handoff_restored")
    if release.st["phase"] not in ("candidate", "return"):
        raise RuntimeError("invalid_handoff_phase")
    release.preflight()
    if selected_slot(release.marker) != previous:
        raise RuntimeError("stale_handoff")
    release.save("observing", method="single_switch", origin=previous, destination=candidate)
    try:
        start = int(time.time())
        select_slot(release.marker, previous, candidate)
        switched = time.monotonic()
        release.save("observing", cutover=start, t0=start)
        release.verify_entry()
        last = 0
        last_progress = switched
        while True:
            if selected_slot(release.marker) != candidate:
                raise RuntimeError("handoff_route_changed")
            sample = release.sample(start)
            successes = check_service_health(sample, candidate)
            if successes < last:
                raise RuntimeError("candidate_evidence_lost")
            if successes > last:
                last_progress = time.monotonic()
            last = successes
            elapsed = time.monotonic() - switched
            if time.monotonic() - last_progress >= 30 and release.admission_stalled():
                raise RuntimeError("candidate_not_making_progress")
            if elapsed >= 120 and successes > 100:
                release.verify_entry()
                release.accept(start, sample)
                return
            if elapsed >= 900:
                raise RuntimeError("insufficient_candidate_traffic")
            time.sleep(2)
    except BaseException:
        # Never kill either generation. A post-commit interruption resumes
        # draining from its durable journal rather than reversing the switch.
        if release.committed():
            raise
        release.restore_previous()
        raise

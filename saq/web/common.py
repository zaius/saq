from __future__ import annotations

import json
import pathlib
import time
import typing as t

from saq.job import Job, Status

if t.TYPE_CHECKING:
    from saq.queue import Queue
    from saq.types import QueueInfo

STATIC_PATH = pathlib.Path(__file__).parent.resolve() / "static"
JOB_FILTERS = {"current", "pending", "queued", "active", "complete", "failed"}
TERMINAL_FILTERS = {
    "complete": [Status.COMPLETE],
    "failed": [Status.FAILED, Status.ABORTED],
}
WEB_JOB_LIMIT = 100
BODY = """
<!DOCTYPE html>
<html>
    <head>
        <meta charset="utf-8">
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <link rel="stylesheet" type="text/css" href="{root_path}/static/pico.min.css">
        <title>SAQ</title>
    </head>
    <body>
        <div id="app"></div>
        <script>const root_path = "{root_path}";</script>
        <script src="{root_path}/static/snabbdom.js"></script>
        <script src="{root_path}/static/app.js"></script>
    </body>
</html>
""".strip()


def render(root_path: str) -> str:
    root_path = root_path.rstrip("/")
    root_path = json.dumps(root_path)[1:-1]
    return BODY.format(root_path=root_path)


def job_dict(job: Job) -> dict:
    return job.to_dict(safe=True)


def _matches_filter(job: dict[str, t.Any], job_filter: str) -> bool:
    status = job.get("status")
    scheduled = job.get("scheduled", 0)
    pending = status == Status.QUEUED and scheduled > time.time()

    if job_filter == "current":
        return True
    if job_filter == "pending":
        return pending
    if job_filter == "queued":
        return status == Status.QUEUED and not pending
    if job_filter == "active":
        return status in {Status.ACTIVE, Status.ABORTING}
    return False


async def queue_info(queue: Queue, job_filter: str) -> QueueInfo:
    if job_filter not in JOB_FILTERS:
        raise ValueError(f"Unknown job filter: {job_filter}")

    info = await queue.info(
        jobs=job_filter not in TERMINAL_FILTERS,
        limit=WEB_JOB_LIMIT,
    )
    statuses = TERMINAL_FILTERS.get(job_filter)
    if statuses is None:
        info["jobs"] = [job for job in info["jobs"] if _matches_filter(job, job_filter)]
        return info

    jobs = [job async for job in queue.iter_jobs(statuses=statuses)]
    jobs.sort(key=lambda job: job.completed, reverse=True)
    info["jobs"] = [job_dict(job) for job in jobs[:WEB_JOB_LIMIT]]
    return info

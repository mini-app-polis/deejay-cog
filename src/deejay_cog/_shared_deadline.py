"""Whether the shared library's run deadline has passed.

The worker stops a run a margin before the Lambda timeout
(:func:`mini_app_polis.lambda_worker.deadline`) and sets the library's run
deadline (:func:`mini_app_polis.deadline.run_deadline`) one request timeout
earlier, so a Google or Spotify retry loop stops short of the timeout
instead of spending the margin on backoff. Past that deadline every such
call fails fast with ``RunDeadlineReached`` — a ``TimeoutError``, which the
flows' ``except Exception`` blocks would take for an ordinary failure. The
flows check :func:`shared_deadline_passed` and turn it into
:class:`~mini_app_polis.lambda_worker.RunOutOfTime` where it matters
(process_new_files), and roll back under ``without_run_deadline()``.
"""

from __future__ import annotations

from mini_app_polis.deadline import run_deadline_passed as shared_deadline_passed

__all__ = ["shared_deadline_passed"]

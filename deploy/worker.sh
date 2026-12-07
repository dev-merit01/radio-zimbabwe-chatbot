#!/bin/sh
set -eu
python deploy/check_environment.py
# Process the existing review backlog independently so live intake and matching
# can start immediately. Each vote commits independently and is safe to retry.
case ",${AIRVOTE_WORKER_QUEUES:-intake,matching,replies}," in
    *,matching,*) python -u manage.py resolve_freeform_votes --apply --once & ;;
esac
exec python -u deploy/run_workers.py

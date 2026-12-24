"""The single source of the etcd image every test container starts from.

The integration cluster, the lifecycle fixture and the README blocks all
take the image from this constant. The `ETCD_IMAGE` environment variable
overrides it, so a run against another supported line needs no code
change — the CI matrix passes the version this way.

Pinned per line to the latest patch at the time of writing; bump
deliberately, with the full integration run against every supported
line. The official images live on gcr.io; the ghcr.io mirror does not
serve the 3.5.x tags.
"""

import os

ETCD_IMAGE = os.environ.get("ETCD_IMAGE", "gcr.io/etcd-development/etcd:v3.5.37")

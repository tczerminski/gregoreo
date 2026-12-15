"""The container images the corpus recorder and the codec comparison run.

Pinned by version and digest, as the actions in ci.yml are: a tag can be
moved, a digest can't. Each digest is the multi-arch index's, so the same
pin runs on arm64 (a Mac) and amd64 (CI).

Why copies of the pins in tests/containers/conftest.py and not an import:
bench/ never imports tests/ (the tests are not a library). Two copies drift,
so tests/test_corpus_collect.py::test_bench_image_pins_match_the_containers_tests
fails the day they do. The third pin, VictoriaMetrics, has no copy: the
containers tests start vmagent, not the single node.
"""

PROMETHEUS_IMAGE = (
    "docker.io/prom/prometheus:v3.17.0"
    "@sha256:a6f2ddb4d32d78318cb4b13444db5bc15121785be19b74599ae1067a9a20761c"
)

# A real exporter: about 640 series of a Linux host (here the container's VM),
# counters and gauges with the values real machines have.
NODE_EXPORTER_IMAGE = (
    "docker.io/prom/node-exporter:v1.13.1"
    "@sha256:7296504d4ada44b7d7ab4431e27e9f9900d8488f8d55842f4b12ae2704e16dfe"
)

# VictoriaMetrics single node, the other side of the codec comparison. Same
# release as the vmagent pinned in tests/containers/conftest.py. The digest is
# the multi-arch OCI index's, read on 2026-12-12 from Docker Hub's registry
# (`Docker-Content-Digest` of GET /v2/victoriametrics/victoria-metrics/manifests/v1.158.0
# with an index Accept header); the same lookup reproduces the vmagent pin's digest.
VICTORIA_METRICS_IMAGE = (
    "docker.io/victoriametrics/victoria-metrics:v1.158.0"
    "@sha256:ba4d76cc1259e3cd11333778b303a9ba3e0929c7d6331888596abb056b31e4af"
)

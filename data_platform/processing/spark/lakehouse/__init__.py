"""Stable Delta lakehouse: one table per logical dataset, full and incremental DP1-DP3.

The transformations stay in ``silver`` and ``gold``. This package owns the stable
storage layout, the processing modes, change detection (Delta Change Data Feed),
progress and the in-batch quality gates.
"""

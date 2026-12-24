"""Tiered Pass/Warn/Fail audit gates and sign-off records.

Checks every DAG step for silent data bugs including row-expansion ratios, orphan keys,
duplicate-key aggregations, column collisions, and operator-specific quality regressions,
requiring explicit acknowledgement before marking warned steps verified.
"""

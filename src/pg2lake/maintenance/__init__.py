"""Keeping Iceberg tables healthy.

  health.py       the 0-100 score and what to do about it, from metadata only
  mergeable.py    which small files the fixes would combine, by name
  repair.py       applies the fixes, and undoes them if any row changed
"""

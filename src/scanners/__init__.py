"""Lazy data scanners for streaming-compatible input."""

from src.scanners.file_scanner import scan_source
from src.scanners.file_scanner import scan_multiple_sources

__all__ = ["scan_source", "scan_multiple_sources"]

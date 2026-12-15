"""Segmented write-ahead log."""

from .core import HEADER, WriteAheadLog, decode_stream, encode_record

__version__ = "0.1.0"
__all__ = ["HEADER", "WriteAheadLog", "decode_stream", "encode_record"]

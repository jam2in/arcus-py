"""Python Driver for Cache"""

from importlib.metadata import version

from ._command.attr import ItemAttributes
from ._command.vector import Metric, Quant, VectorOptions
from .client import Arcus
from .exceptions import (
    ArcusClientError,
    ArcusConnectionError,
    ArcusDecodeError,
    ArcusError,
    ArcusErrorGroup,
    ArcusOperationTimeoutError,
    ArcusPoolTimeoutError,
    ArcusServerError,
)

__version__ = version("arcus-py")

__all__ = [
    "Arcus",
    "ArcusClientError",
    "ArcusConnectionError",
    "ArcusDecodeError",
    "ArcusError",
    "ArcusErrorGroup",
    "ArcusOperationTimeoutError",
    "ArcusPoolTimeoutError",
    "ArcusServerError",
    "ItemAttributes",
    "Metric",
    "Quant",
    "VectorOptions",
    "__version__",
]

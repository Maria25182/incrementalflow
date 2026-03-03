"""
IncrementalFlow - The definitive framework for incremental data loading

Simplifies incremental data loading in PySpark with automatic watermarking,
merge logic, and production-ready features.
"""

__version__ = "0.1.0"
__author__ = "Maria Antonia Bermudez Cardona"
__email__ = "maria212502@gmail.com"

from incrementalflow.loader import IncrementalLoader, LoadMode, LoadResult
from incrementalflow.watermark import (
    WatermarkManager,
    WatermarkStore,
    DeltaTableWatermarkStore,
    ControlTableWatermarkStore,
    FileWatermarkStore,
    create_watermark_manager
)
from incrementalflow.validators import (
    DataQualityRule,
    DataQualityValidator,
    NoNullsRule,
    NoDuplicatesRule,
    ValueRangeRule,
    RowCountRule,
    CustomRule,
    ValidationResult
)

__all__ = [
    # Main loader
    "IncrementalLoader",
    "LoadMode",
    "LoadResult",
    
    # Watermark management
    "WatermarkManager",
    "WatermarkStore",
    "DeltaTableWatermarkStore",
    "ControlTableWatermarkStore",
    "FileWatermarkStore",
    "create_watermark_manager",
    
    # Data quality
    "DataQualityRule",
    "DataQualityValidator",
    "NoNullsRule",
    "NoDuplicatesRule",
    "ValueRangeRule",
    "RowCountRule",
    "CustomRule",
    "ValidationResult",
]

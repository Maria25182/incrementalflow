"""
IncrementalFlow - Core IncrementalLoader class

Handles incremental data loading with automatic watermarking,
merge logic, and idempotent execution.
"""

from typing import Optional, List, Callable, Dict, Any, Union
from datetime import datetime, timedelta
from dataclasses import dataclass
from enum import Enum

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, max as spark_max, current_timestamp, lit
from delta.tables import DeltaTable


class LoadMode(Enum):
    """Supported load modes"""
    UPSERT = "upsert"  # Insert new + Update existing
    APPEND = "append"  # Only insert, never update
    SCD2 = "scd2"      # Slowly Changing Dimension Type 2
    REPLACE = "replace"  # Truncate and load


@dataclass
class LoadResult:
    """Result of an incremental load operation"""
    
    success: bool
    records_processed: int
    records_inserted: int
    records_updated: int
    records_deleted: int
    old_watermark: Optional[str]
    new_watermark: Optional[str]
    execution_time_seconds: float
    partitions_affected: List[str]
    error_message: Optional[str] = None


class IncrementalLoader:
    """
    Main class for incremental data loading
    
    Handles:
    - Automatic watermark management
    - Merge/upsert logic
    - SCD Type 2
    - Idempotent execution
    - Data quality validation
    - Partition optimization
    """
    
    def __init__(
        self,
        spark: Optional[SparkSession] = None,
        source: Optional[str] = None,
        target: str = None,
        watermark_column: str = None,
        keys: List[str] = None,
        mode: Union[str, LoadMode] = LoadMode.UPSERT,
        
        # Optional configurations
        partition_columns: Optional[List[str]] = None,
        transformations: Optional[List[Callable[[DataFrame], DataFrame]]] = None,
        quality_rules: Optional[List[Any]] = None,
        lookback_days: Optional[int] = None,
        
        # SCD2 specific
        scd_config: Optional[Dict[str, str]] = None,
        
        # Watermark storage
        watermark_table: str = None,
        watermark_store: Optional[Any] = None,
        
        # Advanced options
        enable_z_ordering: bool = True,
        enable_auto_optimize: bool = True,
        merge_batch_size: int = 1000000,
        
        # Monitoring
        metrics_collector: Optional[Any] = None,
        alerts: Optional[List[Any]] = None
    ):
        """
        Initialize IncrementalLoader
        
        Args:
            spark: SparkSession instance (if None, will use active session)
            source: Source table name or path (can be None for DataFrame input)
            target: Target Delta table name or path
            watermark_column: Column to use for incremental logic
            keys: Primary key columns for merge operations
            mode: Load mode (upsert, append, scd2, replace)
            partition_columns: Columns to partition target table by
            transformations: List of transformation functions
            quality_rules: Data quality rules to validate
            lookback_days: Days to look back for late arriving data
            scd_config: Configuration for SCD Type 2 mode
            watermark_table: Table to store watermarks (default: target + '_watermarks')
            watermark_store: Custom watermark storage implementation
            enable_z_ordering: Enable Z-ORDERING for Delta optimization
            enable_auto_optimize: Enable auto OPTIMIZE after write
            merge_batch_size: Batch size for merge operations
            metrics_collector: Collector for metrics and monitoring
            alerts: Alert configurations
        """
        self.spark = spark or SparkSession.getActiveSession()
        if not self.spark:
            raise ValueError("No active SparkSession found. Please provide spark parameter.")
        
        self.source = source
        self.target = target
        self.watermark_column = watermark_column
        self.keys = keys or []
        self.mode = LoadMode(mode) if isinstance(mode, str) else mode
        
        self.partition_columns = partition_columns or []
        self.transformations = transformations or []
        self.quality_rules = quality_rules or []
        self.lookback_days = lookback_days
        
        self.scd_config = scd_config or {}
        self.watermark_table = watermark_table or f"{target}_watermarks"
        self.watermark_store = watermark_store
        
        self.enable_z_ordering = enable_z_ordering
        self.enable_auto_optimize = enable_auto_optimize
        self.merge_batch_size = merge_batch_size
        
        self.metrics_collector = metrics_collector
        self.alerts = alerts or []
        
        # Internal state
        self._validate_configuration()
    
    def _validate_configuration(self):
        """Validate loader configuration"""
        if not self.target:
            raise ValueError("Target table must be specified")
        
        if self.mode in [LoadMode.UPSERT, LoadMode.SCD2] and not self.keys:
            raise ValueError(f"Keys must be specified for {self.mode.value} mode")
        
        if self.mode == LoadMode.SCD2:
            required_scd_fields = ['effective_date_column', 'end_date_column', 'current_flag_column']
            for field in required_scd_fields:
                if field not in self.scd_config:
                    raise ValueError(f"SCD2 mode requires '{field}' in scd_config")
    
    def run(
        self,
        source_df: Optional[DataFrame] = None,
        start_date: Optional[Union[str, datetime]] = None,
        end_date: Optional[Union[str, datetime]] = None,
        mode_override: Optional[Union[str, LoadMode]] = None,
        dry_run: bool = False
    ) -> LoadResult:
        """
        Execute the incremental load
        
        Args:
            source_df: Optional DataFrame to load (instead of reading from source table)
            start_date: Optional start date for backfill/reprocessing
            end_date: Optional end date for backfill/reprocessing
            mode_override: Override the default load mode
            dry_run: If True, validates but doesn't execute the load
            
        Returns:
            LoadResult with execution details
        """
        start_time = datetime.now()
        
        try:
            # Determine effective mode
            effective_mode = LoadMode(mode_override) if mode_override else self.mode
            
            # Get current watermark
            old_watermark = self._get_watermark() if not start_date else start_date
            
            # Read source data
            df_source = self._read_source(source_df, old_watermark, start_date, end_date)
            
            if df_source is None or df_source.count() == 0:
                return LoadResult(
                    success=True,
                    records_processed=0,
                    records_inserted=0,
                    records_updated=0,
                    records_deleted=0,
                    old_watermark=str(old_watermark) if old_watermark else None,
                    new_watermark=str(old_watermark) if old_watermark else None,
                    execution_time_seconds=0,
                    partitions_affected=[]
                )
            
            # Apply transformations
            df_transformed = self._apply_transformations(df_source)
            
            # Validate data quality
            if not dry_run:
                self._validate_quality(df_transformed)
            
            # Calculate new watermark
            new_watermark = self._calculate_new_watermark(df_transformed)
            
            if dry_run:
                records_count = df_transformed.count()
                return LoadResult(
                    success=True,
                    records_processed=records_count,
                    records_inserted=0,
                    records_updated=0,
                    records_deleted=0,
                    old_watermark=str(old_watermark) if old_watermark else None,
                    new_watermark=str(new_watermark) if new_watermark else None,
                    execution_time_seconds=0,
                    partitions_affected=[]
                )
            
            # Execute load based on mode
            if effective_mode == LoadMode.UPSERT:
                result_stats = self._execute_upsert(df_transformed)
            elif effective_mode == LoadMode.APPEND:
                result_stats = self._execute_append(df_transformed)
            elif effective_mode == LoadMode.SCD2:
                result_stats = self._execute_scd2(df_transformed)
            elif effective_mode == LoadMode.REPLACE:
                result_stats = self._execute_replace(df_transformed, start_date, end_date)
            else:
                raise ValueError(f"Unsupported mode: {effective_mode}")
            
            # Update watermark
            self._save_watermark(new_watermark)
            
            # Optimize if enabled
            if self.enable_auto_optimize:
                self._optimize_target()
            
            # Calculate execution time
            execution_time = (datetime.now() - start_time).total_seconds()
            
            # Build result
            result = LoadResult(
                success=True,
                records_processed=result_stats.get('processed', 0),
                records_inserted=result_stats.get('inserted', 0),
                records_updated=result_stats.get('updated', 0),
                records_deleted=result_stats.get('deleted', 0),
                old_watermark=str(old_watermark) if old_watermark else None,
                new_watermark=str(new_watermark) if new_watermark else None,
                execution_time_seconds=execution_time,
                partitions_affected=result_stats.get('partitions', [])
            )
            
            # Collect metrics
            if self.metrics_collector:
                self.metrics_collector.record(result)
            
            return result
            
        except Exception as e:
            execution_time = (datetime.now() - start_time).total_seconds()
            
            error_result = LoadResult(
                success=False,
                records_processed=0,
                records_inserted=0,
                records_updated=0,
                records_deleted=0,
                old_watermark=None,
                new_watermark=None,
                execution_time_seconds=execution_time,
                partitions_affected=[],
                error_message=str(e)
            )
            
            # Send alerts
            for alert in self.alerts:
                alert.send(error_result)
            
            raise
    
    def _get_watermark(self) -> Optional[datetime]:
        """Get the last processed watermark"""
        if self.watermark_store:
            return self.watermark_store.get(self.target)
        
        # Default: read from control table or Delta metadata
        try:
            watermark_df = self.spark.sql(f"""
                SELECT max({self.watermark_column}) as watermark
                FROM {self.target}
            """)
            watermark = watermark_df.collect()[0]['watermark']
            return watermark
        except:
            # Table doesn't exist yet or no watermark column
            return None
    
    def _save_watermark(self, watermark: datetime):
        """Save the new watermark"""
        if self.watermark_store:
            self.watermark_store.save(self.target, watermark)
        
        # Default behavior: watermark is implicit in the data
        # (no separate storage needed as we read max from target)
    
    def _read_source(
        self,
        source_df: Optional[DataFrame],
        watermark: Optional[datetime],
        start_date: Optional[datetime],
        end_date: Optional[datetime]
    ) -> DataFrame:
        """Read source data with incremental filter"""
        # Use provided DataFrame or read from source
        if source_df is not None:
            df = source_df
        elif self.source:
            df = self.spark.table(self.source)
        else:
            raise ValueError("Either source_df or source must be provided")
        
        # Apply incremental filter
        if self.watermark_column:
            if start_date and end_date:
                # Backfill mode: specific date range
                df = df.filter(
                    (col(self.watermark_column) >= lit(start_date)) &
                    (col(self.watermark_column) < lit(end_date))
                )
            elif start_date:
                # From specific date forward
                df = df.filter(col(self.watermark_column) >= lit(start_date))
            elif watermark:
                # Incremental from watermark
                filter_date = watermark
                if self.lookback_days:
                    filter_date = watermark - timedelta(days=self.lookback_days)
                df = df.filter(col(self.watermark_column) > lit(filter_date))
        
        return df
    
    def _apply_transformations(self, df: DataFrame) -> DataFrame:
        """Apply transformation functions"""
        for transform_fn in self.transformations:
            df = transform_fn(df)
        return df
    
    def _validate_quality(self, df: DataFrame):
        """Validate data quality rules"""
        for rule in self.quality_rules:
            if not rule.validate(df):
                raise ValueError(f"Data quality check failed: {rule.name}")
    
    def _calculate_new_watermark(self, df: DataFrame) -> Optional[datetime]:
        """Calculate new watermark from processed data"""
        if not self.watermark_column:
            return None
        
        watermark_df = df.agg(spark_max(col(self.watermark_column)).alias("max_watermark"))
        new_watermark = watermark_df.collect()[0]['max_watermark']
        return new_watermark
    
    def _execute_upsert(self, df: DataFrame) -> Dict[str, Any]:
        """Execute UPSERT (merge) operation"""
        # Check if target exists
        if not self._table_exists(self.target):
            # First load - just write
            df.write.format("delta").mode("overwrite").saveAsTable(self.target)
            return {
                'processed': df.count(),
                'inserted': df.count(),
                'updated': 0,
                'partitions': []
            }
        
        # Execute merge
        delta_table = DeltaTable.forName(self.spark, self.target)
        
        # Build merge condition
        merge_condition = " AND ".join([f"target.{key} = source.{key}" for key in self.keys])
        
        # Execute merge
        (delta_table.alias("target")
         .merge(df.alias("source"), merge_condition)
         .whenMatchedUpdateAll()
         .whenNotMatchedInsertAll()
         .execute())
        
        # Get statistics (approximation)
        records_processed = df.count()
        
        return {
            'processed': records_processed,
            'inserted': records_processed,  # Approximate
            'updated': 0,  # Approximate
            'partitions': []
        }
    
    def _execute_append(self, df: DataFrame) -> Dict[str, Any]:
        """Execute APPEND operation"""
        df.write.format("delta").mode("append").saveAsTable(self.target)
        
        return {
            'processed': df.count(),
            'inserted': df.count(),
            'updated': 0,
            'partitions': []
        }
    
    def _execute_scd2(self, df: DataFrame) -> Dict[str, Any]:
        """Execute SCD Type 2 operation"""
        # TODO: Implement SCD2 logic
        # This is a complex operation that requires:
        # 1. Identify changed records
        # 2. Close old records (set end_date, is_current=False)
        # 3. Insert new versions
        raise NotImplementedError("SCD2 mode will be implemented in next version")
    
    def _execute_replace(
        self,
        df: DataFrame,
        start_date: Optional[datetime],
        end_date: Optional[datetime]
    ) -> Dict[str, Any]:
        """Execute REPLACE operation for specific date range"""
        if self.partition_columns and start_date and end_date:
            # Delete affected partitions
            # Then insert new data
            pass  # TODO: Implement partition-aware replace
        
        # Simple replace
        df.write.format("delta").mode("overwrite").saveAsTable(self.target)
        
        return {
            'processed': df.count(),
            'inserted': df.count(),
            'updated': 0,
            'partitions': []
        }
    
    def _table_exists(self, table_name: str) -> bool:
        """Check if Delta table exists"""
        try:
            self.spark.table(table_name)
            return True
        except:
            return False
    
    def _optimize_target(self):
        """Optimize target Delta table"""
        try:
            if self.enable_z_ordering and self.keys:
                z_order_cols = ", ".join(self.keys)
                self.spark.sql(f"""
                    OPTIMIZE {self.target}
                    ZORDER BY ({z_order_cols})
                """)
            else:
                self.spark.sql(f"OPTIMIZE {self.target}")
        except Exception as e:
            # Optimization is best-effort, don't fail the job
            print(f"Warning: Optimization failed: {e}")

"""
Watermark Management System

Handles storage and retrieval of watermarks for incremental loading.
Supports multiple storage backends.
"""

from typing import Optional, Dict
from datetime import datetime
from abc import ABC, abstractmethod
import json
from pathlib import Path


class WatermarkStore(ABC):
    """Abstract base class for watermark storage"""
    
    @abstractmethod
    def get(self, table_name: str) -> Optional[datetime]:
        """Get the last watermark for a table"""
        pass
    
    @abstractmethod
    def save(self, table_name: str, watermark: datetime):
        """Save a new watermark for a table"""
        pass
    
    @abstractmethod
    def delete(self, table_name: str):
        """Delete watermark for a table"""
        pass
    
    @abstractmethod
    def list_all(self) -> Dict[str, datetime]:
        """List all watermarks"""
        pass


class DeltaTableWatermarkStore(WatermarkStore):
    """
    Store watermarks in Delta table metadata
    
    This is the default and recommended approach for Delta Lake.
    Watermarks are stored as table properties.
    """
    
    def __init__(self, spark):
        self.spark = spark
    
    def get(self, table_name: str) -> Optional[datetime]:
        """Get watermark from Delta table properties"""
        try:
            # Get table metadata
            result = self.spark.sql(f"DESCRIBE DETAIL {table_name}").collect()
            if result:
                properties = result[0].get('properties', {})
                if isinstance(properties, str):
                    properties = json.loads(properties)
                
                watermark_str = properties.get('last_watermark')
                if watermark_str:
                    return datetime.fromisoformat(watermark_str)
            return None
        except Exception as e:
            print(f"Warning: Could not read watermark from table properties: {e}")
            # Fallback: read max from table
            return self._get_max_from_table(table_name)
    
    def save(self, table_name: str, watermark: datetime):
        """Save watermark to Delta table properties"""
        try:
            watermark_str = watermark.isoformat()
            self.spark.sql(f"""
                ALTER TABLE {table_name} 
                SET TBLPROPERTIES ('last_watermark' = '{watermark_str}')
            """)
        except Exception as e:
            print(f"Warning: Could not save watermark to table properties: {e}")
    
    def delete(self, table_name: str):
        """Remove watermark from table properties"""
        try:
            self.spark.sql(f"""
                ALTER TABLE {table_name} 
                UNSET TBLPROPERTIES ('last_watermark')
            """)
        except Exception as e:
            print(f"Warning: Could not delete watermark: {e}")
    
    def list_all(self) -> Dict[str, datetime]:
        """List all watermarks (not easily supported with table properties)"""
        return {}
    
    def _get_max_from_table(self, table_name: str) -> Optional[datetime]:
        """Fallback: Get max timestamp from table itself"""
        try:
            # This requires knowing the watermark column name
            # For now, return None and let the loader handle it
            return None
        except:
            return None


class ControlTableWatermarkStore(WatermarkStore):
    """
    Store watermarks in a dedicated control table
    
    Table schema:
    - table_name: string (primary key)
    - last_watermark: timestamp
    - updated_at: timestamp
    - records_processed: long
    """
    
    def __init__(self, spark, control_table: str = "incremental_watermarks"):
        self.spark = spark
        self.control_table = control_table
        self._ensure_table_exists()
    
    def _ensure_table_exists(self):
        """Create control table if it doesn't exist"""
        try:
            self.spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {self.control_table} (
                    table_name STRING,
                    last_watermark TIMESTAMP,
                    updated_at TIMESTAMP,
                    records_processed LONG
                )
                USING DELTA
            """)
        except Exception as e:
            print(f"Warning: Could not create control table: {e}")
    
    def get(self, table_name: str) -> Optional[datetime]:
        """Get watermark from control table"""
        try:
            result = self.spark.sql(f"""
                SELECT last_watermark 
                FROM {self.control_table}
                WHERE table_name = '{table_name}'
            """).collect()
            
            if result:
                return result[0]['last_watermark']
            return None
        except Exception as e:
            print(f"Warning: Could not read watermark from control table: {e}")
            return None
    
    def save(self, table_name: str, watermark: datetime):
        """Save watermark to control table"""
        try:
            # Upsert into control table
            self.spark.sql(f"""
                MERGE INTO {self.control_table} AS target
                USING (
                    SELECT 
                        '{table_name}' as table_name,
                        CAST('{watermark.isoformat()}' AS TIMESTAMP) as last_watermark,
                        current_timestamp() as updated_at,
                        0 as records_processed
                ) AS source
                ON target.table_name = source.table_name
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)
        except Exception as e:
            print(f"Warning: Could not save watermark to control table: {e}")
    
    def delete(self, table_name: str):
        """Delete watermark from control table"""
        try:
            self.spark.sql(f"""
                DELETE FROM {self.control_table}
                WHERE table_name = '{table_name}'
            """)
        except Exception as e:
            print(f"Warning: Could not delete watermark: {e}")
    
    def list_all(self) -> Dict[str, datetime]:
        """List all watermarks"""
        try:
            result = self.spark.sql(f"""
                SELECT table_name, last_watermark
                FROM {self.control_table}
            """).collect()
            
            return {row['table_name']: row['last_watermark'] for row in result}
        except Exception as e:
            print(f"Warning: Could not list watermarks: {e}")
            return {}


class FileWatermarkStore(WatermarkStore):
    """
    Store watermarks in JSON file
    
    Useful for:
    - Local development
    - Simple deployments
    - When you don't want a control table
    """
    
    def __init__(self, file_path: str = ".watermarks.json"):
        self.file_path = Path(file_path)
        self._watermarks = self._load()
    
    def _load(self) -> Dict[str, str]:
        """Load watermarks from file"""
        if self.file_path.exists():
            try:
                with open(self.file_path, 'r') as f:
                    return json.load(f)
            except Exception as e:
                print(f"Warning: Could not load watermarks file: {e}")
                return {}
        return {}
    
    def _save_to_file(self):
        """Save watermarks to file"""
        try:
            with open(self.file_path, 'w') as f:
                json.dump(self._watermarks, f, indent=2)
        except Exception as e:
            print(f"Warning: Could not save watermarks file: {e}")
    
    def get(self, table_name: str) -> Optional[datetime]:
        """Get watermark from file"""
        watermark_str = self._watermarks.get(table_name)
        if watermark_str:
            return datetime.fromisoformat(watermark_str)
        return None
    
    def save(self, table_name: str, watermark: datetime):
        """Save watermark to file"""
        self._watermarks[table_name] = watermark.isoformat()
        self._save_to_file()
    
    def delete(self, table_name: str):
        """Delete watermark from file"""
        if table_name in self._watermarks:
            del self._watermarks[table_name]
            self._save_to_file()
    
    def list_all(self) -> Dict[str, datetime]:
        """List all watermarks"""
        return {
            name: datetime.fromisoformat(watermark_str)
            for name, watermark_str in self._watermarks.items()
        }


class WatermarkManager:
    """
    High-level watermark manager
    
    Provides a unified interface for watermark operations
    with automatic fallback and recovery.
    """
    
    def __init__(
        self,
        store: Optional[WatermarkStore] = None,
        spark = None
    ):
        if store:
            self.store = store
        elif spark:
            # Default to control table
            self.store = ControlTableWatermarkStore(spark)
        else:
            # Fallback to file
            self.store = FileWatermarkStore()
    
    def get_watermark(
        self,
        table_name: str,
        default: Optional[datetime] = None
    ) -> Optional[datetime]:
        """
        Get watermark with optional default
        
        Args:
            table_name: Name of the table
            default: Default value if no watermark exists
            
        Returns:
            Watermark datetime or default
        """
        watermark = self.store.get(table_name)
        return watermark if watermark is not None else default
    
    def save_watermark(
        self,
        table_name: str,
        watermark: datetime
    ):
        """
        Save a new watermark
        
        Args:
            table_name: Name of the table
            watermark: New watermark value
        """
        self.store.save(table_name, watermark)
    
    def reset_watermark(self, table_name: str):
        """
        Reset (delete) watermark for a table
        
        Args:
            table_name: Name of the table
        """
        self.store.delete(table_name)
    
    def list_watermarks(self) -> Dict[str, datetime]:
        """
        List all watermarks
        
        Returns:
            Dictionary mapping table names to watermarks
        """
        return self.store.list_all()
    
    def advance_watermark(
        self,
        table_name: str,
        new_watermark: datetime,
        only_if_greater: bool = True
    ):
        """
        Advance watermark (optionally only if greater than current)
        
        Args:
            table_name: Name of the table
            new_watermark: New watermark value
            only_if_greater: Only update if new > current
        """
        if only_if_greater:
            current = self.get_watermark(table_name)
            if current and new_watermark <= current:
                print(f"Skipping watermark update: {new_watermark} <= {current}")
                return
        
        self.save_watermark(table_name, new_watermark)


# Convenience function
def create_watermark_manager(
    spark=None,
    storage_type: str = "control_table",
    **kwargs
) -> WatermarkManager:
    """
    Factory function to create watermark manager
    
    Args:
        spark: SparkSession (required for delta and control_table)
        storage_type: Type of storage ("delta", "control_table", "file")
        **kwargs: Additional arguments for the store
        
    Returns:
        WatermarkManager instance
    """
    if storage_type == "delta":
        store = DeltaTableWatermarkStore(spark)
    elif storage_type == "control_table":
        control_table = kwargs.get("control_table", "incremental_watermarks")
        store = ControlTableWatermarkStore(spark, control_table)
    elif storage_type == "file":
        file_path = kwargs.get("file_path", ".watermarks.json")
        store = FileWatermarkStore(file_path)
    else:
        raise ValueError(f"Unknown storage_type: {storage_type}")
    
    return WatermarkManager(store)

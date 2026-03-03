"""
Data Quality Validation System

Provides rules and validators to ensure data quality
before loading into target tables.
"""

from typing import List, Optional, Callable, Any, Dict
from dataclasses import dataclass
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, isnan, when, sum as spark_sum


@dataclass
class ValidationResult:
    """Result of a validation rule"""
    rule_name: str
    passed: bool
    message: str
    records_affected: int = 0
    details: Dict[str, Any] = None


class DataQualityRule:
    """
    Base class for data quality rules
    
    A rule checks a specific quality aspect of the data
    and returns a ValidationResult.
    """
    
    def __init__(self, name: str, error_on_failure: bool = True):
        self.name = name
        self.error_on_failure = error_on_failure
    
    def validate(self, df: DataFrame) -> ValidationResult:
        """
        Validate the DataFrame
        
        Args:
            df: DataFrame to validate
            
        Returns:
            ValidationResult
        """
        raise NotImplementedError("Subclasses must implement validate()")
    
    @staticmethod
    def no_nulls(columns: List[str], name: Optional[str] = None) -> 'NoNullsRule':
        """
        Rule: No null values in specified columns
        
        Args:
            columns: List of column names to check
            name: Optional custom name for the rule
            
        Returns:
            NoNullsRule instance
        """
        return NoNullsRule(columns, name)
    
    @staticmethod
    def no_duplicates(columns: List[str], name: Optional[str] = None) -> 'NoDuplicatesRule':
        """
        Rule: No duplicate values based on specified columns
        
        Args:
            columns: List of columns that should be unique
            name: Optional custom name for the rule
            
        Returns:
            NoDuplicatesRule instance
        """
        return NoDuplicatesRule(columns, name)
    
    @staticmethod
    def value_range(
        column: str,
        min_val: Optional[float] = None,
        max_val: Optional[float] = None,
        name: Optional[str] = None
    ) -> 'ValueRangeRule':
        """
        Rule: Values must be within specified range
        
        Args:
            column: Column name to check
            min_val: Minimum value (inclusive)
            max_val: Maximum value (inclusive)
            name: Optional custom name for the rule
            
        Returns:
            ValueRangeRule instance
        """
        return ValueRangeRule(column, min_val, max_val, name)
    
    @staticmethod
    def row_count(
        min_rows: Optional[int] = None,
        max_rows: Optional[int] = None,
        name: Optional[str] = None
    ) -> 'RowCountRule':
        """
        Rule: DataFrame must have row count within range
        
        Args:
            min_rows: Minimum number of rows
            max_rows: Maximum number of rows
            name: Optional custom name for the rule
            
        Returns:
            RowCountRule instance
        """
        return RowCountRule(min_rows, max_rows, name)
    
    @staticmethod
    def custom(
        check_function: Callable[[DataFrame], bool],
        name: str,
        error_message: str = "Custom validation failed"
    ) -> 'CustomRule':
        """
        Rule: Custom validation function
        
        Args:
            check_function: Function that takes DataFrame and returns bool
            name: Name for the rule
            error_message: Message to show on failure
            
        Returns:
            CustomRule instance
        """
        return CustomRule(check_function, name, error_message)


class NoNullsRule(DataQualityRule):
    """Rule to check for null values in specified columns"""
    
    def __init__(self, columns: List[str], name: Optional[str] = None):
        super().__init__(name or f"no_nulls_{','.join(columns)}")
        self.columns = columns
    
    def validate(self, df: DataFrame) -> ValidationResult:
        """Check for nulls in columns"""
        total_nulls = 0
        null_details = {}
        
        for column in self.columns:
            if column not in df.columns:
                return ValidationResult(
                    rule_name=self.name,
                    passed=False,
                    message=f"Column '{column}' does not exist",
                    records_affected=0
                )
            
            null_count = df.filter(col(column).isNull()).count()
            total_nulls += null_count
            
            if null_count > 0:
                null_details[column] = null_count
        
        passed = total_nulls == 0
        message = (
            f"No null values found in {len(self.columns)} column(s)"
            if passed
            else f"Found {total_nulls} null value(s) in columns: {null_details}"
        )
        
        return ValidationResult(
            rule_name=self.name,
            passed=passed,
            message=message,
            records_affected=total_nulls,
            details=null_details
        )


class NoDuplicatesRule(DataQualityRule):
    """Rule to check for duplicate records"""
    
    def __init__(self, columns: List[str], name: Optional[str] = None):
        super().__init__(name or f"no_duplicates_{','.join(columns)}")
        self.columns = columns
    
    def validate(self, df: DataFrame) -> ValidationResult:
        """Check for duplicates based on columns"""
        total_rows = df.count()
        distinct_rows = df.select(self.columns).distinct().count()
        
        duplicate_count = total_rows - distinct_rows
        passed = duplicate_count == 0
        
        message = (
            f"No duplicate records found"
            if passed
            else f"Found {duplicate_count} duplicate record(s)"
        )
        
        return ValidationResult(
            rule_name=self.name,
            passed=passed,
            message=message,
            records_affected=duplicate_count,
            details={"total_rows": total_rows, "distinct_rows": distinct_rows}
        )


class ValueRangeRule(DataQualityRule):
    """Rule to check if values are within specified range"""
    
    def __init__(
        self,
        column: str,
        min_val: Optional[float] = None,
        max_val: Optional[float] = None,
        name: Optional[str] = None
    ):
        super().__init__(name or f"range_{column}")
        self.column = column
        self.min_val = min_val
        self.max_val = max_val
    
    def validate(self, df: DataFrame) -> ValidationResult:
        """Check if values are in range"""
        if self.column not in df.columns:
            return ValidationResult(
                rule_name=self.name,
                passed=False,
                message=f"Column '{self.column}' does not exist",
                records_affected=0
            )
        
        # Build filter condition
        filters = []
        if self.min_val is not None:
            filters.append(col(self.column) < self.min_val)
        if self.max_val is not None:
            filters.append(col(self.column) > self.max_val)
        
        if not filters:
            return ValidationResult(
                rule_name=self.name,
                passed=True,
                message="No range constraints specified",
                records_affected=0
            )
        
        # Combine filters with OR
        condition = filters[0]
        for f in filters[1:]:
            condition = condition | f
        
        out_of_range = df.filter(condition).count()
        passed = out_of_range == 0
        
        range_str = f"[{self.min_val or '-∞'}, {self.max_val or '∞'}]"
        message = (
            f"All values in '{self.column}' are within range {range_str}"
            if passed
            else f"Found {out_of_range} value(s) outside range {range_str}"
        )
        
        return ValidationResult(
            rule_name=self.name,
            passed=passed,
            message=message,
            records_affected=out_of_range
        )


class RowCountRule(DataQualityRule):
    """Rule to check if row count is within expected range"""
    
    def __init__(
        self,
        min_rows: Optional[int] = None,
        max_rows: Optional[int] = None,
        name: Optional[str] = None
    ):
        super().__init__(name or "row_count")
        self.min_rows = min_rows
        self.max_rows = max_rows
    
    def validate(self, df: DataFrame) -> ValidationResult:
        """Check if row count is in range"""
        row_count = df.count()
        
        passed = True
        issues = []
        
        if self.min_rows is not None and row_count < self.min_rows:
            passed = False
            issues.append(f"row count {row_count} < minimum {self.min_rows}")
        
        if self.max_rows is not None and row_count > self.max_rows:
            passed = False
            issues.append(f"row count {row_count} > maximum {self.max_rows}")
        
        message = (
            f"Row count {row_count} is within expected range"
            if passed
            else f"Row count validation failed: {', '.join(issues)}"
        )
        
        return ValidationResult(
            rule_name=self.name,
            passed=passed,
            message=message,
            records_affected=row_count if not passed else 0,
            details={"row_count": row_count}
        )


class CustomRule(DataQualityRule):
    """Rule with custom validation logic"""
    
    def __init__(
        self,
        check_function: Callable[[DataFrame], bool],
        name: str,
        error_message: str = "Custom validation failed"
    ):
        super().__init__(name)
        self.check_function = check_function
        self.error_message = error_message
    
    def validate(self, df: DataFrame) -> ValidationResult:
        """Execute custom validation"""
        try:
            passed = self.check_function(df)
            message = (
                f"Custom validation '{self.name}' passed"
                if passed
                else self.error_message
            )
            
            return ValidationResult(
                rule_name=self.name,
                passed=passed,
                message=message,
                records_affected=0 if passed else df.count()
            )
        except Exception as e:
            return ValidationResult(
                rule_name=self.name,
                passed=False,
                message=f"Custom validation failed with error: {str(e)}",
                records_affected=0
            )


class DataQualityValidator:
    """
    Orchestrates multiple data quality rules
    
    Validates a DataFrame against a list of rules and
    provides aggregated results.
    """
    
    def __init__(self, rules: List[DataQualityRule]):
        self.rules = rules
    
    def validate(self, df: DataFrame) -> List[ValidationResult]:
        """
        Validate DataFrame against all rules
        
        Args:
            df: DataFrame to validate
            
        Returns:
            List of ValidationResult objects
        """
        results = []
        
        for rule in self.rules:
            result = rule.validate(df)
            results.append(result)
            
            # If rule requires error on failure and it failed, raise
            if rule.error_on_failure and not result.passed:
                raise ValueError(
                    f"Data quality validation failed: {result.rule_name} - {result.message}"
                )
        
        return results
    
    def validate_and_report(self, df: DataFrame) -> Dict[str, Any]:
        """
        Validate and return structured report
        
        Args:
            df: DataFrame to validate
            
        Returns:
            Dictionary with validation summary
        """
        results = self.validate(df)
        
        passed_rules = [r for r in results if r.passed]
        failed_rules = [r for r in results if not r.passed]
        
        return {
            "total_rules": len(results),
            "passed": len(passed_rules),
            "failed": len(failed_rules),
            "all_passed": len(failed_rules) == 0,
            "results": [
                {
                    "rule": r.rule_name,
                    "passed": r.passed,
                    "message": r.message,
                    "records_affected": r.records_affected,
                    "details": r.details
                }
                for r in results
            ]
        }
    
    def print_report(self, df: DataFrame):
        """Print formatted validation report"""
        report = self.validate_and_report(df)
        
        print("\n" + "=" * 70)
        print("📊 DATA QUALITY VALIDATION REPORT")
        print("=" * 70)
        print(f"Total Rules: {report['total_rules']}")
        print(f"✅ Passed: {report['passed']}")
        print(f"❌ Failed: {report['failed']}")
        print(f"Overall: {'✅ ALL CHECKS PASSED' if report['all_passed'] else '❌ VALIDATION FAILED'}")
        print("=" * 70)
        
        for result in report['results']:
            icon = "✅" if result['passed'] else "❌"
            print(f"\n{icon} {result['rule']}")
            print(f"   {result['message']}")
            if result['records_affected'] > 0:
                print(f"   Records affected: {result['records_affected']}")
        
        print("\n" + "=" * 70 + "\n")

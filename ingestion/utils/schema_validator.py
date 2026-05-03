# ingestion/utils/schema_validator.py

from typing import Dict, Any, List, Optional, Type, Union

class SchemaValidator:
    """
    Simple schema validator for ingestion records.
    Validates types and presence of mandatory fields.
    """

    def __init__(self, schema: Dict[str, Dict[str, Any]]):
        """
        schema = {
            "field_name": {"type": type, "required": bool},
            ...
        }
        """
        self.schema = schema

    def validate(self, record: Dict[str, Any]) -> List[str]:
        """
        Validates a single record. Returns a list of error messages.
        Empty list means the record is valid.
        """
        errors = []
        
        for field, rules in self.schema.items():
            # Check required fields
            if rules.get("required", False) and field not in record:
                errors.append(f"Missing required field: '{field}'")
                continue
            
            # Check types if field is present
            if field in record and record[field] is not None:
                expected_type = rules.get("type")
                if expected_type and not isinstance(record[field], expected_type):
                    actual_type = type(record[field]).__name__
                    errors.append(
                        f"Invalid type for '{field}': expected {expected_type.__name__}, "
                        f"got {actual_type}"
                    )
                    
        return errors

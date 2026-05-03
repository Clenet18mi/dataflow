from typing import Dict, List, Any, Optional

class SchemaValidator:
    def __init__(self, schema: Dict[str, type], required_fields: List[str]):
        self.schema = schema
        self.required_fields = required_fields

    def validate(self, data: Dict[str, Any]) -> List[str]:
        errors = []
        
        # Check missing fields
        for field in self.required_fields:
            if field not in data:
                errors.append(f"Missing required field: {field}")
        
        # Check types
        for field, value in data.items():
            if field in self.schema and value is not None:
                if not isinstance(value, self.schema[field]):
                    errors.append(
                        f"Invalid type for {field}: expected {self.schema[field]}, got {type(value)}"
                    )
        
        return errors

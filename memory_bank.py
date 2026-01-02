"""
Memory Bank - Simple in-memory cache with persistence
"""
import json
import os
from typing import Any, Dict, Optional
from datetime import datetime


class MemoryBank:
    def __init__(self, persist_file: Optional[str] = None):
        self._data: Dict[str, Any] = {}
        self._persist_file = persist_file
        if persist_file and os.path.exists(persist_file):
            self._load()
    
    def store(self, key: str, value: Any) -> None:
        """Store a value with timestamp"""
        self._data[key] = {
            'value': value,
            'timestamp': datetime.now().isoformat()
        }
        if self._persist_file:
            self._save()
    
    def get(self, key: str, default: Any = None) -> Any:
        """Get stored value"""
        item = self._data.get(key)
        return item['value'] if item else default
    
    def exists(self, key: str) -> bool:
        """Check if key exists"""
        return key in self._data
    
    def delete(self, key: str) -> bool:
        """Delete a key"""
        if key in self._data:
            del self._data[key]
            if self._persist_file:
                self._save()
            return True
        return False
    
    def clear(self) -> None:
        """Clear all data"""
        self._data.clear()
        if self._persist_file:
            self._save()
    
    def keys(self) -> list:
        """Get all keys"""
        return list(self._data.keys())
    
    def _save(self) -> None:
        """Save to file"""
        with open(self._persist_file, 'w') as f:
            json.dump(self._data, f, indent=2)
    
    def _load(self) -> None:
        """Load from file"""
        with open(self._persist_file, 'r') as f:
            self._data = json.load(f)